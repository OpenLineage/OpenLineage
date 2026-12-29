# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from typing import Any

import attr


def _convert_environment_variables(value: Any) -> list[str]:
    """Normalize the allowlist to a list of names.

    A plain string is one name, or several separated by ``;`` like the dataset
    trimmer settings. Without this, a string config makes the membership test
    in ``_collect_environment_variables`` a substring test, so variables whose
    names appear inside the configured name are collected too.
    """
    if value is None:
        return []
    if isinstance(value, str):
        return [name.strip() for name in value.split(";") if name.strip()]
    if isinstance(value, (list, tuple)):
        names: list[str] = []
        for name in value:
            if not isinstance(name, str):
                msg = f"environment_variables entries must be strings, got {type(name).__name__}"
                raise TypeError(msg)
            if name.strip():
                names.append(name.strip())
        return names
    msg = f"environment_variables must be a string or a list of strings, got {type(value).__name__}"
    raise TypeError(msg)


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
