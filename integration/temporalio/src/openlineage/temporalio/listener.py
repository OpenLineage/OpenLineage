# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

# Warning: this integration is experimental and in active development.

import datetime
import logging
import os

from .adapter import TemporalOpenLineageAdapter
from openlineage.client.uuid import generate_static_uuid
from openlineage.client.run import RunState
from temporalio import activity, workflow
from temporalio.worker import (
    ActivityInboundInterceptor, 
    ExecuteActivityInput, 
    WorkflowInboundInterceptor, 
    WorkflowOutboundInterceptor, 
    ExecuteWorkflowInput, 
    Interceptor, 
    WorkflowInterceptorClassInput
)


JOB_NAMESPACE: str = os.environ.get("OPENLINEAGE_NAMESPACE", "default")

logger: logging.Logger = logging.getLogger(__name__)

def build_run_id(
    execution_time: datetime, run_name: str, namespace: str
) -> str:
    """
    Build a deterministic UUID for the OpenLineage run based on the execution
    time, run name, and namespace.
    """

    return str(
        generate_static_uuid(
            instant=execution_time,
            data=f"{namespace}.{run_name}".encode(),
        )
    )


class TemporalOpenLineageInboundActivityListener(ActivityInboundInterceptor):
    def __init__(self, next: ActivityInboundInterceptor):
        super().__init__(
            next=next
        )
        self._ol_adapter=TemporalOpenLineageAdapter()
    
    async def execute_activity(self, input: ExecuteActivityInput) -> any:
        try:
            info = activity.info()
        except Exception as e:
            logger.error(f"Failed to retrieve activity info: {e}")
            raise

        task_name = info.activity_type
        event_time = info.started_time
        # event_time = datetime.datetime.now() # option instead of info.started_time
        scheduled_time = info.scheduled_time
        event_run_id = build_run_id(event_time, task_name, JOB_NAMESPACE)

        try:
            result = await self.next.execute_activity(input)
        except Exception:
            self._ol_adapter.create_and_emit_task_event(
                event_run_id, RunState.FAILED, event_time, scheduled_time, task_name
            )

        self._ol_adapter.create_and_emit_task_event(
            event_run_id, RunState.START, event_time, scheduled_time, task_name
        )

        duration_ms = (datetime.datetime.now().astimezone() - event_time).total_seconds() * 1000
        event_time = event_time + datetime.timedelta(milliseconds=duration_ms)
        self._ol_adapter.create_and_emit_task_event(
            event_run_id, RunState.COMPLETE, event_time, scheduled_time, task_name
        )
        return result

class TemporalOpenLineageInboundWorkflowListener(Interceptor):

    def __init__(
        self
    ) -> None:
        self._ol_adapter = TemporalOpenLineageAdapter()


    def workflow_interceptor_class(
        self, input: WorkflowInterceptorClassInput
    ) -> type[WorkflowInboundInterceptor]:
        """Return the inbound interceptor class used to scope graphs per run."""
        graphs = self._graphs
        entrypoints = self._entrypoints
        streaming_topic = self._streaming_topic

        class Inbound(WorkflowInboundInterceptor):
            def init(self, outbound: WorkflowOutboundInterceptor) -> None:
                super().init(outbound)

            async def execute_workflow(self, input: ExecuteWorkflowInput) -> Any:
                try:
                    info = workflow.info()
                    print(f"Workflow info: {info}")
                except Exception as e:
                    logger.error(f"Failed to retrieve workflow info: {e}")
                    raise

                # task_name = info.workflow_type
                # event_time = info.started_time
                # scheduled_time = info.scheduled_time
                # event_run_id = build_run_id(event_time, task_name, JOB_NAMESPACE)

                # try:
                #     result = await self.next.execute_workflow(input)
                # except Exception:
                #     self._ol_adapter.create_and_emit_task_event(
                #         event_run_id, RunState.FAILED, event_time, scheduled_time, task_name
                #     )
                #     raise

                # self._ol_adapter.create_and_emit_task_event(
                #     event_run_id, RunState.START, event_time, scheduled_time, task_name
                # )

                # duration_ms = (datetime.datetime.now().astimezone() - event_time).total_seconds() * 1000
                # event_time = event_time + datetime.timedelta(milliseconds=duration_ms)
                # self._ol_adapter.create_and_emit_task_event(
                #     event_run_id, RunState.COMPLETE, event_time, scheduled_time, task_name
                # )
                # return result

        return Inbound