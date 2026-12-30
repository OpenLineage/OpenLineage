
# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

from typing import Optional
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager

from .listener import TemporalOpenLineageInboundActivityListener, TemporalOpenLineageInboundWorkflowListener
from temporalio.plugin import SimplePlugin
from temporalio.worker import ActivityInboundInterceptor, Interceptor, WorkerConfig, WorkflowOutboundInterceptor


class OpenLineagePlugin(SimplePlugin):
    def __init__(self, config: Optional[dict] = None) -> None:
        self._config = config
        super().__init__(
            name="OpenLineage-plugin",
            interceptors=[OpenLineageWorkerInterceptor()] 
        )
    
    @property
    def config(self) -> dict:
        return self._config

class OpenLineageWorkerInterceptor(Interceptor):
    def __init__(
        self, run_context: Callable[[], AbstractAsyncContextManager[None]] | None = None
    ):
        self.run_context = run_context
        self.config = self.configure_worker(WorkerConfig())

    def configure_worker(self, config: WorkerConfig) -> WorkerConfig:
        config["plugins"] = [self]
        return config
    
    def intercept_activity(
        self, next: ActivityInboundInterceptor
    ) -> ActivityInboundInterceptor:
        return TemporalOpenLineageInboundActivityListener(next)

