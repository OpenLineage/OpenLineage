# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import asyncio
import contextlib
import dataclasses
import json
import logging
import os
import signal
import sqlite3
from collections import OrderedDict
from datetime import datetime
from pathlib import Path

import httpx
from openlineage.client.event_v2 import RunState
from openlineage.client.uuid import generate_static_uuid
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import ArtifactFilter, ArtifactFilterTaskRunId
from prefect.events.clients import get_events_subscriber
from prefect.events.filters import EventFilter, EventNameFilter
from prefect.events.schemas.events import Event
from prefect.exceptions import ObjectNotFound, PrefectHTTPStatusError
from prefect.settings import PREFECT_HOME

from openlineage_prefect.prefect_adapter.adapter import (
    DatasetInfo,
    DeploymentInfo,
    FlowInfo,
    PrefectOpenLineageAdapter,
    TaskInfo,
)

TASK_NAME_ERR_MSG = "TASK_NAME_TYPE must be either 'base' or 'full'."
TASK_NAME_TYPE = os.environ.get("TASK_NAME_TYPE") or os.environ.get("JOB_NAME_TYPE", "base")
if TASK_NAME_TYPE not in ("base", "full"):
    raise ValueError(TASK_NAME_ERR_MSG)
JOB_NAMESPACE: str = os.environ.get("OPENLINEAGE_NAMESPACE") or "default"
FLOW_NAME_ERR_MSG = "FLOW_NAME_TYPE must be either 'flow' or 'flow-run'."
FLOW_NAME_TYPE: str = os.environ.get("FLOW_NAME_TYPE") or "flow"
if FLOW_NAME_TYPE not in ("flow", "flow-run"):
    raise ValueError(FLOW_NAME_ERR_MSG)
MAX_CACHED_FLOW_RUNS = 128
MAX_CACHED_FLOW_RUN_STATES = 10_000
MAX_CACHED_EVENT_IDS = 10_000
EVENT_PROCESSING_WORKERS = 4
SUBSCRIBER_RETRY_INITIAL_DELAY = 1.0
SUBSCRIBER_RETRY_MAX_DELAY = 60.0
SUBSCRIBER_RETRY_RESET_AFTER = 300.0
EVENT_ID_CACHE_PATH = Path(
    os.environ.get(
        "OPENLINEAGE_PREFECT_EVENT_ID_CACHE_PATH",
        str(PREFECT_HOME.value() / "openlineage-prefect-event-ids.sqlite"),
    )
)


logger: logging.Logger = logging.getLogger(__name__)


class PrefectOpenLineageListener:
    def __init__(
        self,
        client=None,
        ol_adapter=None,
    ):
        self.client = client or get_client()
        self.ol_adapter = ol_adapter or PrefectOpenLineageAdapter()
        self.related_deployment_info: OrderedDict[str, DeploymentInfo] = OrderedDict()
        self.cached_flow_info: dict = {}
        self.flow_run_states: OrderedDict[str, tuple[int | None, RunState]] = OrderedDict()
        self._event_id_cache: sqlite3.Connection | None = None
        self._in_flight_event_ids: set[str] = set()
        self.filter_criteria = EventFilter(
            event=EventNameFilter(
                prefix=[
                    "prefect.task-run.",
                    "prefect.flow-run.",
                ]
            ),
        )

    def _cache_related_deployment_info(self, flow_run_id: str, deployment_info: DeploymentInfo) -> None:
        self.related_deployment_info[flow_run_id] = deployment_info
        self.related_deployment_info.move_to_end(flow_run_id)
        while len(self.related_deployment_info) > MAX_CACHED_FLOW_RUNS:
            evicted_flow_run_id, _ = self.related_deployment_info.popitem(last=False)
            self.cached_flow_info.pop(evicted_flow_run_id, None)

    def _get_related_deployment_info(self, flow_run_id: str) -> DeploymentInfo:
        deployment_info = self.related_deployment_info[flow_run_id]
        self.related_deployment_info.move_to_end(flow_run_id)
        return deployment_info

    def _normalize_flow_run_event_state(
        self, flow_run_id: str, event_state: RunState, run_count: int | None = None
    ) -> RunState | None:
        previous = self.flow_run_states.get(flow_run_id)
        if previous is None:
            return event_state

        previous_run_count, previous_state = previous
        self.flow_run_states.move_to_end(flow_run_id)
        if run_count is not None and previous_run_count is not None:
            if run_count < previous_run_count:
                return None
            if run_count > previous_run_count:
                return RunState.RUNNING if event_state == RunState.START else event_state
        if previous_state in (RunState.COMPLETE, RunState.FAIL, RunState.ABORT):
            return None
        if event_state == RunState.START and previous_state in (RunState.START, RunState.RUNNING):
            return RunState.RUNNING
        return event_state

    def _record_flow_run_event_state(
        self, flow_run_id: str, event_state: RunState, run_count: int | None = None
    ) -> None:
        self.flow_run_states[flow_run_id] = (run_count, event_state)
        self.flow_run_states.move_to_end(flow_run_id)
        while len(self.flow_run_states) > MAX_CACHED_FLOW_RUN_STATES:
            self.flow_run_states.popitem(last=False)

    @staticmethod
    def _get_prefect_run_count(event: Event) -> int | None:
        try:
            return int(event.resource.get("prefect.run-count"))
        except (TypeError, ValueError):
            return None

    def _get_event_id_cache(self) -> sqlite3.Connection:
        if self._event_id_cache is None:
            EVENT_ID_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
            self._event_id_cache = sqlite3.connect(EVENT_ID_CACHE_PATH, timeout=30)
            self._event_id_cache.execute(
                "CREATE TABLE IF NOT EXISTS processed_event_ids (event_id TEXT PRIMARY KEY)"
            )
            self._event_id_cache.commit()
        return self._event_id_cache

    def _is_duplicate_event(self, event: Event) -> bool:
        event_id = str(event.id)
        if event_id in self._in_flight_event_ids:
            return True

        event_id_cache = self._get_event_id_cache()
        with event_id_cache:
            event_id_cache.execute("BEGIN IMMEDIATE")
            is_duplicate = (
                event_id_cache.execute(
                    "SELECT 1 FROM processed_event_ids WHERE event_id = ?",
                    (event_id,),
                ).fetchone()
                is not None
            )
            if is_duplicate:
                event_id_cache.execute("DELETE FROM processed_event_ids WHERE event_id = ?", (event_id,))
                event_id_cache.execute("INSERT INTO processed_event_ids (event_id) VALUES (?)", (event_id,))
            return is_duplicate

    def _reserve_event(self, event: Event) -> bool:
        if self._is_duplicate_event(event):
            return False
        self._in_flight_event_ids.add(str(event.id))
        return True

    def _record_processed_event(self, event: Event) -> None:
        event_id_cache = self._get_event_id_cache()
        with event_id_cache:
            event_id_cache.execute("DELETE FROM processed_event_ids WHERE event_id = ?", (str(event.id),))
            event_id_cache.execute(
                "INSERT INTO processed_event_ids (event_id) VALUES (?)",
                (str(event.id),),
            )
            event_id_cache.execute(
                """
                DELETE FROM processed_event_ids
                WHERE rowid IN (
                    SELECT rowid FROM processed_event_ids
                    ORDER BY rowid DESC
                    LIMIT -1 OFFSET ?
                )
                """,
                (MAX_CACHED_EVENT_IDS,),
            )

    def _close_event_id_cache(self) -> None:
        if self._event_id_cache is not None:
            self._event_id_cache.close()
            self._event_id_cache = None

    @staticmethod
    def _is_relevant_event(event: Event) -> bool:
        try:
            prefect_state = event.resource.get("prefect.state-type").lower()
        except AttributeError:
            logger.info("Failed to get Prefect state for event %s", event.event)
            return False
        return prefect_state in {"running", "completed", "cancelled", "failed", "crashed"}

    @staticmethod
    def _event_partition_key(event: Event) -> str:
        if event.event.startswith("prefect.flow-run."):
            return event.resource.id

        for related_resource in event.related:
            if related_resource.get("prefect.resource.role") == "flow-run":
                return related_resource.get("prefect.resource.id") or event.resource.id

        return event.resource.id

    async def _process_queued_event(self, event: Event, prefect_version: str | None) -> bool:
        entity_type = event.event.split(".")[1]
        try:
            prefect_state = event.resource.get("prefect.state-type").lower()
        except AttributeError:
            logger.info("Failed to get Prefect state for event %s", event.event)
            return False

        if prefect_state not in {"running", "completed", "cancelled", "failed", "crashed"}:
            return False
        if prefect_state == "running" and event.resource.get("prefect.state-name") != "Running":
            event_state = RunState.RUNNING
        else:
            event_state = self.convert_prefect_state_to_ol_state(prefect_state)

        if entity_type == "flow-run":
            await self.collect_and_process_flow_runs(prefect_version, event, event_state)
        elif entity_type == "task-run":
            await self.collect_and_process_task_runs(prefect_version, event, event_state)
        else:
            return False
        return True

    async def _process_event_queue(
        self, queue: asyncio.Queue[Event | None], prefect_version: str | None
    ) -> None:
        while True:
            event = await queue.get()
            processed = False
            try:
                if event is None:
                    return

                try:
                    processed = await self._process_queued_event(event, prefect_version)
                except Exception:
                    logger.exception("Error processing Prefect event %s", event.event)
            finally:
                if event is not None:
                    event_id = str(event.id)
                    try:
                        if processed:
                            self._record_processed_event(event)
                    except Exception:
                        logger.exception("Failed to record processed Prefect event %s", event_id)
                    finally:
                        self._in_flight_event_ids.discard(event_id)
                queue.task_done()

    def build_run_id(
        self, execution_time: datetime, run_name: str, namespace: str, prefect_run_id: str
    ) -> str:
        """
        Builds a deterministic UUID for the OpenLineage run based on the execution
        time, run name, and namespace.
        """
        return str(
            generate_static_uuid(
                instant=execution_time,
                data=f"{namespace}.{run_name}.{prefect_run_id}".encode(),
            )
        )

    def get_base_name(self, run_name: str, dynamic_key: str | None) -> str:
        suffix = f"-{str(dynamic_key)[:3]}" if dynamic_key else None
        return run_name.removesuffix(suffix) if suffix and run_name.endswith(suffix) else run_name

    async def get_deployment_info(self, flow_run_id: str) -> DeploymentInfo:
        """
        Retrieves the deployment information for a given flow run. When no deployment
        is found, the flow run and namespace are returned.
        """
        flow_run = await self.client.read_flow_run(flow_run_id)

        parent_deployment_info = await self._get_parent_deployment_info(flow_run, flow_run_id)
        if parent_deployment_info is not None:
            return parent_deployment_info

        if not flow_run.deployment_id:
            logger.info("No deployment ID found for flow run: %s", flow_run_id)
            return DeploymentInfo(
                namespace=JOB_NAMESPACE,
                flow_run=flow_run,
            )

        try:
            deployment = await self.client.read_deployment(flow_run.deployment_id)
        except (ObjectNotFound, PrefectHTTPStatusError):
            logger.info("No deployment found for deployment ID: %s", flow_run.deployment_id)
            return DeploymentInfo(
                namespace=JOB_NAMESPACE,
                flow_run=flow_run,
            )
        env = (deployment.job_variables or {}).get("env") or {}
        ns = env.get("OPENLINEAGE_NAMESPACE") or JOB_NAMESPACE
        return DeploymentInfo(
            id=str(deployment.id),
            created=deployment.created,
            updated=deployment.updated,
            name=deployment.name,
            namespace=ns,
            flow_run=flow_run,
        )

    async def _get_parent_deployment_info(self, flow_run, flow_run_id: str) -> DeploymentInfo | None:
        parent_task_run_id = flow_run.parent_task_run_id
        if not parent_task_run_id:
            return None

        try:
            parent_task_run = await self.client.read_task_run(parent_task_run_id)
            parent_flow_run_id = parent_task_run.flow_run_id
            if parent_flow_run_id is None:
                logger.warning(
                    "Parent task run %s has no flow run ID; using the subflow's deployment information.",
                    parent_task_run_id,
                )
                return None
            parent_deployment_info = await self.get_deployment_info(str(parent_flow_run_id))
        except (ObjectNotFound, PrefectHTTPStatusError, httpx.HTTPError):
            logger.info(
                "Could not retrieve deployment information for parent of flow run %s.",
                flow_run_id,
                exc_info=True,
            )
            return None

        return DeploymentInfo(
            id=parent_deployment_info.id,
            created=parent_deployment_info.created,
            updated=parent_deployment_info.updated,
            name=parent_deployment_info.name,
            namespace=parent_deployment_info.namespace,
            flow_run=flow_run,
            parent_flow_run=parent_deployment_info.flow_run,
        )

    async def get_flow_info(self, flow_run) -> FlowInfo:
        """
        Retrieves the start time, name and namespace for a given flow run.
        """
        flow_id = flow_run.flow_id
        flow_name = (
            flow_run.name if FLOW_NAME_TYPE == "flow-run" else (await self.client.read_flow(flow_id)).name
        )

        return FlowInfo(
            start_time=flow_run.start_time,
            name=flow_name,
            namespace=JOB_NAMESPACE,
            event_time=None,
            state_msg=None,
        )

    async def _get_parent_run_details(
        self, deployment_info: DeploymentInfo
    ) -> tuple[str | None, str | None, str | None]:
        parent_flow_run = deployment_info.parent_flow_run
        if parent_flow_run is None:
            return None, None, None

        try:
            parent_flow_info = await self.get_flow_info(parent_flow_run)
            if parent_flow_info.start_time is None:
                logger.info(
                    "No start time found for parent flow run %s. ParentRunFacet will not be included.",
                    parent_flow_run.id,
                )
                return None, None, None

            parent_run_id = self.build_run_id(
                parent_flow_info.start_time,
                parent_flow_info.name,
                deployment_info.namespace,
                str(parent_flow_run.id),
            )
        except (AttributeError, ObjectNotFound, PrefectHTTPStatusError, httpx.HTTPError):
            logger.info("Failed to build parent flow run information.", exc_info=True)
            return None, None, None

        return parent_run_id, parent_flow_info.name, deployment_info.namespace

    async def get_prefect_version(self) -> str | None:
        """Retrieves the Prefect version from the Prefect API."""
        try:
            return await self.client.api_version()
        except (httpx.HTTPError, json.JSONDecodeError):
            logger.info(
                "Could not retrieve the Prefect version from the Prefect API.",
                exc_info=True,
            )
            return None

    def process_artifact_description(self, artifact) -> str | None:
        desc = artifact.get("description")
        if not isinstance(desc, str) or "ol-dataset" not in desc:
            return None
        for sep in ("_", "-"):
            candidate = desc.rsplit(sep, 1)[-1].lower()
            if candidate in ("input", "output"):
                return candidate
        logger.warning("Invalid dataset_type in artifact description.")
        return None

    async def get_artifacts_by_task_run(self, run_id: str) -> list[dict]:
        """
        Retrieve artifacts associated with a given task run ID. Returns
        a list of dictionaries containing the URI, table, and dataset type
        for each artifact.
        """
        try:
            artifacts = await self.client.read_artifacts(
                artifact_filter=ArtifactFilter(task_run_id=ArtifactFilterTaskRunId(any_=[run_id]))
            )
        except (httpx.HTTPError, json.JSONDecodeError):
            logger.warning("Failed to retrieve artifacts for task run %s", run_id, exc_info=True)
            return []
        dataset_info = []
        for artifact in artifacts:
            artifact_data = artifact.model_dump(mode="json")
            dataset_type = self.process_artifact_description(artifact_data)
            if dataset_type is None:
                logger.debug(
                    "Failed to retrieve dataset_type from artifact description for task run %s", run_id
                )
                continue
            try:
                data_list = json.loads(artifact_data["data"])
                if len(data_list) > 1:
                    logger.warning(
                        "Artifact data contains multiple entries for task run %s. "
                        "Creating event for first entry.",
                        run_id,
                    )
            except (json.JSONDecodeError, TypeError):
                logger.warning("Failed to parse artifact data for task run %s", run_id)
                data_list = []
            try:
                uri = data_list[0]["database_uri"]
            except (KeyError, IndexError, TypeError):
                logger.warning("Failed to retrieve database_uri from artifact data for task run %s", run_id)
                uri = None
            try:
                table = data_list[0]["table"]
            except (KeyError, IndexError, TypeError):
                logger.warning("Failed to retrieve table from artifact data for task run %s", run_id)
                table = None
            if not uri or not table or dataset_type not in ("input", "output"):
                continue
            if not isinstance(uri, str) or not isinstance(table, str):
                logger.warning("Invalid URI or table type for task run %s", run_id)
                continue
            dataset_info.append({"uri": uri, "table": table, "dataset_type": dataset_type})
        return dataset_info

    async def collect_and_process_flow_runs(  # NOQA: C901
        self, prefect_version: str, event: Event, event_state: RunState
    ) -> None:
        """Retrieve the flow runs for a given event and emit OpenLineage events."""

        for res in event.related:
            if res["prefect.resource.role"] == "flow":
                flow_run_id = event.resource.id.split(".")[-1]
                run_count = self._get_prefect_run_count(event)
                normalized_state = self._normalize_flow_run_event_state(flow_run_id, event_state, run_count)
                if normalized_state is None:
                    logger.debug("Skipping stale or duplicate event for flow run %s", flow_run_id)
                    return
                event_state = normalized_state
                logger.info("Processing flow run %s with state %s", flow_run_id, event_state)
                prefect_state_msg = (
                    event.payload.get("validated_state", {}).get("message")
                    or event.resource.get("prefect.state-message")
                    or ""
                    if event_state in [RunState.FAIL, RunState.ABORT]
                    else ""
                )
                event_time = event.occurred
                if event_state != RunState.START:
                    try:
                        related_deployment_info = self._get_related_deployment_info(flow_run_id)
                    except KeyError:
                        related_deployment_info = await self.get_deployment_info(flow_run_id)
                    try:
                        flow_info = self.cached_flow_info[flow_run_id]
                    except KeyError:
                        flow_info = await self.get_flow_info(related_deployment_info.flow_run)
                        if flow_info.start_time is None:
                            logger.info(
                                "No start time found for flow run %s. Flow %s event will not be emitted.",
                                flow_run_id,
                                event_state,
                            )
                            self.related_deployment_info.pop(flow_run_id, None)
                            self.cached_flow_info.pop(flow_run_id, None)
                            continue

                else:
                    related_deployment_info = await self.get_deployment_info(flow_run_id)
                    flow_info = await self.get_flow_info(related_deployment_info.flow_run)
                    if flow_info.start_time is None:
                        logger.info(
                            "No start time found for flow run %s. Flow %s event will not be emitted.",
                            flow_run_id,
                            event_state,
                        )
                        continue
                    self._cache_related_deployment_info(flow_run_id, related_deployment_info)
                    self.cached_flow_info[flow_run_id] = flow_info

                try:
                    ol_flow_run_id: str = self.build_run_id(
                        flow_info.start_time,
                        flow_info.name,
                        related_deployment_info.namespace,
                        flow_run_id,
                    )
                except AttributeError:
                    logger.info(
                        "Failed to build OpenLineage run id for Flow %s. Flow %s event will not be emitted.",
                        flow_run_id,
                        event_state,
                    )
                    continue

                parent_run_id, parent_job_name, parent_namespace = await self._get_parent_run_details(
                    related_deployment_info
                )
                flow_info = dataclasses.replace(
                    flow_info,
                    event_time=event_time,
                    namespace=related_deployment_info.namespace,
                    state_msg=prefect_state_msg,
                    parent_run_id=parent_run_id,
                    parent_job_name=parent_job_name,
                    parent_namespace=parent_namespace,
                )

                try:
                    await asyncio.to_thread(
                        self.ol_adapter.create_and_emit_flow_event,
                        run_id=ol_flow_run_id,
                        event_type=event_state,
                        flow_info=flow_info,
                        prefect_version=prefect_version,
                        deployment=related_deployment_info if related_deployment_info.id else None,
                    )
                    self._record_flow_run_event_state(flow_run_id, event_state, run_count)
                finally:
                    if event_state in [RunState.COMPLETE, RunState.FAIL, RunState.ABORT]:
                        self.related_deployment_info.pop(flow_run_id, None)
                        self.cached_flow_info.pop(flow_run_id, None)

    def process_task_run_event(self, event: Event, event_state: RunState):
        event_time = event.occurred
        task_run = event.payload.get("task_run") or {}
        expected_start_time = task_run.get("expected_start_time")
        prefect_task_run_id = event.resource.id.split(".")[-1]
        raw_start_time = task_run.get("start_time")
        if not raw_start_time:
            logger.info(
                "No start time found for task run %s. An event will not be emitted.", prefect_task_run_id
            )
            return None
        prefect_state_msg = (
            event.payload.get("validated_state", {}).get("message")
            or event.resource.get("prefect.state-message")
            or ""
            if event_state in [RunState.FAIL, RunState.ABORT]
            else ""
        )
        task_name = (
            self.get_base_name(event.resource.name, task_run.get("dynamic_key"))
            if TASK_NAME_TYPE == "base"
            else event.resource.name
        )
        return {
            "event_time": event_time,
            "expected_start_time": expected_start_time,
            "prefect_task_run_id": prefect_task_run_id,
            "start_time": datetime.fromisoformat(raw_start_time.replace("Z", "+00:00")),
            "prefect_state_msg": prefect_state_msg,
            "task_name": task_name,
        }

    async def process_datasets(self, prefect_task_run_id: str) -> DatasetInfo:
        input_datasets = []
        output_datasets = []
        datasets = await self.get_artifacts_by_task_run(prefect_task_run_id)
        input_datasets = [
            dataset for dataset in datasets if (datasets and dataset["dataset_type"] == "input")
        ]
        output_datasets = [
            dataset for dataset in datasets if (datasets and dataset["dataset_type"] == "output")
        ]
        return DatasetInfo(input_datasets=input_datasets, output_datasets=output_datasets)

    async def collect_and_process_task_runs(  # NOQA: C901
        self, prefect_version: str, event: Event, event_state: RunState
    ) -> None:
        """Retrieves the task runs for a given event and emits OpenLineage events."""

        task_run_data = self.process_task_run_event(event, event_state)
        if not task_run_data:
            return

        flow_run_id = ""
        for res in event.related:
            resource_id = res.get("prefect.resource.id", "")
            if res.get("prefect.resource.role") == "flow-run" and resource_id.startswith("prefect.flow-run."):
                flow_run_id = resource_id.removeprefix("prefect.flow-run.")
                break

        # Skip task runs that are not related to a flow run (e.g., standalone task runs)
        if not flow_run_id:
            logger.info(
                "No flow run ID found for task run %s. An event will not be emitted.",
                task_run_data["prefect_task_run_id"],
            )
            return

        try:
            related_deployment_info = self._get_related_deployment_info(flow_run_id)
        except KeyError:
            related_deployment_info = await self.get_deployment_info(flow_run_id)
            self._cache_related_deployment_info(flow_run_id, related_deployment_info)

        # Skip task runs without a start time
        try:
            ol_task_run_id: str = self.build_run_id(
                task_run_data["start_time"],
                task_run_data["task_name"],
                related_deployment_info.namespace,
                task_run_data["prefect_task_run_id"],
            )
        except AttributeError:
            logger.info(
                "No start time found for task run %s. An event will not be emitted.",
                task_run_data["prefect_task_run_id"],
            )
            return

        # Get datasets from Prefect Artifacts for task runs with terminal states (COMPLETE, FAIL, ABORT)
        dataset_info = DatasetInfo(input_datasets=[], output_datasets=[])
        if event_state in [RunState.COMPLETE, RunState.FAIL, RunState.ABORT]:
            dataset_info = await self.process_datasets(task_run_data["prefect_task_run_id"])

        # Get flow run info for ParentRunFacet
        try:
            flow_info = self.cached_flow_info[flow_run_id]
        except KeyError:
            flow_info = await self.get_flow_info(related_deployment_info.flow_run)
            if flow_info.start_time is not None:
                self.cached_flow_info[flow_run_id] = flow_info

        ol_flow_run_id = ""
        try:
            ol_flow_run_id = self.build_run_id(
                flow_info.start_time,
                flow_info.name,
                related_deployment_info.namespace,
                flow_run_id,
            )
        except AttributeError:
            logger.info(
                "Failed to build OpenLineage run id for Flow %s. \
                ParentRunFacet will not be included.",
                related_deployment_info.flow_run,
            )
        task_info = TaskInfo(
            run_id=ol_task_run_id,
            event_time=task_run_data["event_time"],
            name=task_run_data["task_name"],
            namespace=related_deployment_info.namespace,
            event_type=event_state,
            expected_start_time=task_run_data["expected_start_time"],
            prefect_version=prefect_version,
            state_msg=task_run_data["prefect_state_msg"],
        )

        await asyncio.to_thread(
            self.ol_adapter.create_and_emit_task_event,
            task_info=task_info,
            flow_run_id=ol_flow_run_id,
            flow_name=flow_info.name,
            deployment=related_deployment_info,
            datasets=dataset_info,
        )

    def convert_prefect_state_to_ol_state(self, prefect_state: str) -> RunState:
        """Converts a Prefect state to an OpenLineage RunState."""
        state_mapping = {
            "running": RunState.START,
            "completed": RunState.COMPLETE,
            "cancelled": RunState.ABORT,
            "failed": RunState.FAIL,
            "crashed": RunState.FAIL,
        }
        return state_mapping[prefect_state.lower()]

    async def _collect_subscriber_events(
        self,
        event_queues: list[asyncio.Queue[Event | None]],
        workers: list[asyncio.Task[None]],
    ) -> None:
        async with get_events_subscriber(filter=self.filter_criteria) as subscriber:
            prefect_version = await self.get_prefect_version()
            if not workers:
                workers.extend(
                    asyncio.create_task(self._process_event_queue(queue, prefect_version))
                    for queue in event_queues
                )

            async for event in subscriber:
                if not self._is_relevant_event(event):
                    continue
                if not self._reserve_event(event):
                    logger.debug("Skipping duplicate Prefect event %s", event.id)
                    continue
                queue_index = hash(self._event_partition_key(event)) % len(event_queues)
                try:
                    await event_queues[queue_index].put(event)
                except BaseException:
                    self._in_flight_event_ids.discard(str(event.id))
                    raise

    async def collect_and_process_runs(self) -> None:
        """Collects and processes Prefect events."""
        event_queues: list[asyncio.Queue[Event | None]] = [
            asyncio.Queue() for _ in range(EVENT_PROCESSING_WORKERS)
        ]
        workers: list[asyncio.Task[None]] = []
        retry_delay = SUBSCRIBER_RETRY_INITIAL_DELAY
        loop = asyncio.get_running_loop()
        try:
            async with self.client:
                try:
                    while True:
                        attempt_started = loop.time()
                        try:
                            await self._collect_subscriber_events(event_queues, workers)
                            logger.warning("Prefect event subscriber closed; reconnecting.")
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            logger.exception("Prefect event subscriber failed; reconnecting.")

                        if loop.time() - attempt_started >= SUBSCRIBER_RETRY_RESET_AFTER:
                            retry_delay = SUBSCRIBER_RETRY_INITIAL_DELAY
                        logger.info("Reconnecting to Prefect event subscriber in %.1f seconds.", retry_delay)
                        await asyncio.sleep(retry_delay)
                        retry_delay = min(retry_delay * 2, SUBSCRIBER_RETRY_MAX_DELAY)
                finally:
                    if workers:
                        for queue in event_queues:
                            await queue.put(None)
                        await asyncio.gather(*workers, return_exceptions=True)
        finally:
            try:
                self._close_event_id_cache()
            finally:
                await asyncio.to_thread(self.ol_adapter.client.close)


async def main():
    task = asyncio.current_task()
    with contextlib.suppress(NotImplementedError):
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        await PrefectOpenLineageListener().collect_and_process_runs()
    except asyncio.CancelledError:
        logger.info("Shutting down PrefectOpenLineageListener.")


if __name__ == "__main__":
    asyncio.run(main())
