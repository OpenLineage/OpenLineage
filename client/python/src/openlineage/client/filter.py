# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import logging
import re
import warnings

import attr
from openlineage.client.event_v2 import RunEvent as RunEvent_v2
from openlineage.client.utils import config_value_to_str

with warnings.catch_warnings():
    warnings.simplefilter("ignore", DeprecationWarning)
    from openlineage.client.run import RunEvent

log = logging.getLogger(__name__)
RunEventType = RunEvent | RunEvent_v2


def _filter_value_to_str(value: object) -> str | None:
    # Unlike optional facet settings, an invalid filter value raises instead
    # of being skipped with a warning: dropping the filter would silently
    # send events it was configured to exclude. Only an absent value is None.
    if value is None:
        return None
    return config_value_to_str(value)


@attr.define
class FilterConfig:
    type: str | None = attr.field(default=None, converter=_filter_value_to_str)
    match: str | None = attr.field(default=None, converter=_filter_value_to_str)
    regex: str | None = attr.field(default=None, converter=_filter_value_to_str)


class Filter:
    def filter_event(self, event: RunEventType) -> RunEventType | None: ...


class ExactMatchFilter(Filter):
    def __init__(self, match: str) -> None:
        self.match = match

    def filter_event(self, event: RunEventType) -> RunEventType | None:
        if self.match == event.job.name:
            log.debug("Job name `%s` matches exactly `%s`.", event.job.name, self.match)
            return None
        return event


class RegexFilter(Filter):
    def __init__(self, regex: str) -> None:
        self.pattern = re.compile(regex)

    def filter_event(self, event: RunEventType) -> RunEventType | None:
        if self.pattern.match(event.job.name):
            log.debug("Job name `%s` matches regex `%s`.", event.job.name, self.pattern.pattern)
            return None
        return event


def create_filter(conf: FilterConfig) -> Filter | None:
    if not conf.type:
        log.warning("OpenLineage filter config must have a `type`.")
        return None
    if conf.type == "exact":
        if not conf.match:
            log.warning("OpenLineage filter of type `exact` must have a `match` value.")
            return None
        log.debug("Creating ExactMatchFilter with match='%s'", conf.match)
        return ExactMatchFilter(match=conf.match)
    if conf.type == "regex":
        if not conf.regex:
            log.warning("OpenLineage filter of type `regex` must have a `regex` value.")
            return None
        log.debug("Creating RegexFilter with regex='%s'", conf.regex)
        return RegexFilter(regex=conf.regex)
    log.warning("Unsupported OpenLineage filter type: `%s`", conf.type)
    return None
