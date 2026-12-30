# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import logging
from typing import Any

import attr

log = logging.getLogger(__name__)


def _convert_environment_variables(value: Any) -> list[str]:
    """Keep only the documented list-of-names form of the allowlist.

    Anything else is ignored with a warning instead of raising, so a bad
    config value cannot stop the client from being created. A plain string
    in particular must not reach ``_collect_environment_variables``, where
    its membership test would become substring matching and collect
    variables whose names appear inside the configured name. Invalid list
    entries (for example an empty YAML list item, which parses as None)
    are skipped the same way. The offending value is not logged.
    """
    if not isinstance(value, list):
        log.warning(
            "Ignoring invalid `environment_variables` config of type %s: "
            "expected a list of environment variable names.",
            type(value).__name__,
        )
        return []
    names: list[str] = []
    for name in value:
        if isinstance(name, str):
            if name.strip():
                names.append(name.strip())
        else:
            log.warning(
                "Ignoring invalid `environment_variables` entry of type %s: "
                "expected an environment variable name.",
                type(name).__name__,
            )
    return names


@attr.define
class SourceCodeLocationConfig:
    disabled: bool = True
    repo_url: str | None = None
    version: str | None = None
    tag: str | None = None
    branch: str | None = None
    pull_request_number: str | None = None


@attr.define
class FacetsConfig:
    environment_variables: list[str] = attr.field(factory=list, converter=_convert_environment_variables)
    source_code_location: SourceCodeLocationConfig = attr.field(factory=SourceCodeLocationConfig)
