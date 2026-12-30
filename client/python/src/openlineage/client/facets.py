# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import attr
from openlineage.client.utils import optional_config_value_to_str


@attr.define
class SourceCodeLocationConfig:
    disabled: bool = True
    repo_url: str | None = attr.field(default=None, converter=optional_config_value_to_str)
    version: str | None = attr.field(default=None, converter=optional_config_value_to_str)
    tag: str | None = attr.field(default=None, converter=optional_config_value_to_str)
    branch: str | None = attr.field(default=None, converter=optional_config_value_to_str)
    pull_request_number: str | None = attr.field(default=None, converter=optional_config_value_to_str)


@attr.define
class FacetsConfig:
    environment_variables: list[str] = attr.field(factory=list)
    source_code_location: SourceCodeLocationConfig = attr.field(factory=SourceCodeLocationConfig)
