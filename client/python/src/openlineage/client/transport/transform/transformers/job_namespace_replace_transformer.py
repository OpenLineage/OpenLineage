# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from openlineage.client import event_v2
from openlineage.client.facet_v2 import parent_job, parent_run
from openlineage.client.transport.transform.transform import EventTransformer

if TYPE_CHECKING:
    from openlineage.client.client import Event

log = logging.getLogger(__name__)


class JobNamespaceReplaceTransformer(EventTransformer):
    """EventTransformer that replaces the Job namespace in OpenLineage events."""

    def __init__(self, properties: dict[str, Any]) -> None:
        if not properties.get("new_job_namespace"):
            msg = f"`new_job_namespace` not passed to {self.__class__.__name__}"
            raise RuntimeError(msg)
        self.new_job_namespace = properties["new_job_namespace"]
        self.include_parent_facet = str(properties.get("include_parent_facet", "true")).lower() == "true"
        super().__init__(properties=properties)

    def transform(self, event: Event) -> Event | None:
        if not isinstance(event, (event_v2.RunEvent, event_v2.JobEvent)):  # These events have Job
            log.warning(
                "Unsupported type: expected `RunEvent` or `JobEvent`, got `%s`. Skipping transformation.",
                type(event),
            )
            return event

        log.debug(
            "Replacing OpenLineage job namespace: `%s` with: `%s` for single event.",
            event.job.namespace,
            self.new_job_namespace,
        )
        event.job.namespace = self.new_job_namespace

        if not self.include_parent_facet:
            log.debug(
                "Set `include_parent_facet` to True to include replacement in "
                "ParentJobFacet and ParentRunFacet."
            )
            return event

        self._replace_in_parent_job_facet(event)

        if not isinstance(event, event_v2.RunEvent):
            log.debug("Only `RunEvent` can have ParentRunFacet, skipping replacement in ParentRunFacet.")
            return event

        if not event.run.facets or not event.run.facets.get("parent"):
            log.debug("Parent run facet not found, skipping replacement in ParentRunFacet.")
            return event

        parent_facet = event.run.facets["parent"]
        if not isinstance(parent_facet, parent_run.ParentRunFacet):
            log.warning(
                "Run facet `parent` is a `%s`, not a ParentRunFacet: its job namespace was not replaced "
                "and no longer matches the event's job namespace.",
                type(parent_facet).__name__,
            )
            return event
        self._replace_parent_facet_namespaces(parent_facet)

        return event

    def _replace_in_parent_job_facet(self, event: event_v2.RunEvent | event_v2.JobEvent) -> None:
        if not event.job.facets or not event.job.facets.get("parent"):
            log.debug("Parent job facet not found, skipping replacement in ParentJobFacet.")
            return

        parent_job_facet = event.job.facets["parent"]
        if not isinstance(parent_job_facet, parent_job.ParentJobFacet):
            log.warning(
                "Job facet `parent` is a `%s`, not a ParentJobFacet: its job namespace was not replaced "
                "and no longer matches the event's job namespace.",
                type(parent_job_facet).__name__,
            )
            return
        self._replace_parent_facet_namespaces(parent_job_facet)

    def _replace_parent_facet_namespaces(
        self, parent_facet: parent_job.ParentJobFacet | parent_run.ParentRunFacet
    ) -> None:
        log.debug(
            "Replacing parent OpenLineage job namespace: `%s` with: `%s` for single event.",
            parent_facet.job.namespace,
            self.new_job_namespace,
        )
        parent_facet.job.namespace = self.new_job_namespace

        if parent_facet.root:
            log.debug(
                "Replacing root OpenLineage job namespace: `%s` with: `%s` for single event.",
                parent_facet.root.job.namespace,
                self.new_job_namespace,
            )
            parent_facet.root.job.namespace = self.new_job_namespace
