# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from typing import TYPE_CHECKING

from openlineage.client import event_v2
from openlineage.client.run import JobEvent, RunEvent

if TYPE_CHECKING:
    from openlineage.client.client import Event


def should_use_async_transport(
    async_transport_rules: dict[str, dict[str, bool]],
    event: Event,
) -> bool:
    """Return whether ``event`` matches the async transport rules.

    The most specific matching rule wins, regardless of declaration order:
    exact integration and job type, exact integration with ``*`` job type,
    ``*`` integration with exact job type, then the double wildcard. Matching
    is case-insensitive, and for case-variant duplicate keys the first
    declared value wins. Events without a job type facet fall back to the
    double wildcard rule.
    """
    rules: dict[str, dict[str, bool]] = {}
    for rule_integration, job_type_rules in async_transport_rules.items():
        normalized = rules.setdefault(rule_integration.lower(), {})
        for rule_job_type, use_async in (job_type_rules or {}).items():
            normalized.setdefault(rule_job_type.lower(), use_async)

    double_wildcard = rules.get("*", {}).get("*", False)

    if not isinstance(event, (RunEvent, JobEvent, event_v2.RunEvent, event_v2.JobEvent)):
        return double_wildcard

    job_facets = event.job.facets
    if not job_facets:
        return double_wildcard

    job_type_facet = job_facets.get("jobType")
    if not job_type_facet:
        return double_wildcard

    integration = (getattr(job_type_facet, "integration", "") or "").lower()
    job_type = (getattr(job_type_facet, "jobType", "") or "").lower()

    if not integration:
        return double_wildcard

    candidates = [(integration, job_type), (integration, "*"), ("*", job_type), ("*", "*")]
    for rule_integration, rule_job_type in candidates:
        job_type_rules = rules.get(rule_integration, {})
        if rule_job_type in job_type_rules:
            return job_type_rules[rule_job_type]
    return False
