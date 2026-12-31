# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
import pathlib
import tempfile
from unittest import mock

import pytest
from openlineage.client.generator.base import (
    BASE_IDS,
    DEPENDENT_REQUIRED,
    SCHEMA_URLS,
    camel_to_snake,
    collect_dependent_required,
    deep_merge_dicts,
    load_specs,
    parse_additional_data,
    parse_and_generate,
    separate_imports,
)


def test_camel_to_snake() -> None:
    assert camel_to_snake("camelCase") == "camel_case"
    assert camel_to_snake("CamelCase") == "camel_case"
    assert camel_to_snake("HTTPResponse") == "http_response"
    assert camel_to_snake("already_snake") == "already_snake"
    assert camel_to_snake("DatasetFacet") == "dataset_facet"


def test_deep_merge_dicts() -> None:
    # Test basic merge
    dict1 = {"a": 1, "b": 2}
    dict2 = {"b": 3, "c": 4}
    result = deep_merge_dicts(dict1, dict2)
    assert result == {"a": 1, "b": 3, "c": 4}

    # Test nested dictionaries
    dict1 = {"a": 1, "nested": {"x": 1, "y": 2}}
    dict2 = {"b": 3, "nested": {"y": 3, "z": 4}}
    result = deep_merge_dicts(dict1, dict2)
    assert result == {"a": 1, "b": 3, "nested": {"x": 1, "y": 3, "z": 4}}


def test_parse_additional_data() -> None:
    # Reset global dictionaries
    SCHEMA_URLS.clear()
    BASE_IDS.clear()
    DEPENDENT_REQUIRED.clear()

    spec = {
        "$id": "https://openlineage.io/spec/facets/1-0-0/TestFacet.json",
        "$defs": {
            "TestFacet": {
                "type": "object",
                "dependentRequired": {"namespace": ["name"]},
            },
            "AnotherFacet": {"type": "object"},
        },
    }

    parse_additional_data(spec, "TestFacet.json")

    assert (
        SCHEMA_URLS["TestFacet"] == "https://openlineage.io/spec/facets/1-0-0/TestFacet.json#/$defs/TestFacet"
    )
    assert (
        SCHEMA_URLS["AnotherFacet"]
        == "https://openlineage.io/spec/facets/1-0-0/TestFacet.json#/$defs/AnotherFacet"
    )
    assert BASE_IDS["TestFacet.json"] == "https://openlineage.io/spec/facets/1-0-0/TestFacet.json"
    assert DEPENDENT_REQUIRED == {"TestFacet": {"namespace": ["name"]}}


def test_collect_dependent_required_merges_inline_all_of() -> None:
    schema = {
        "dependentRequired": {"namespace": ["name"]},
        "allOf": [
            {"$ref": "#/$defs/Base"},
            {"dependentRequired": {"namespace": ["runId"], "name": ["namespace"]}},
        ],
    }

    assert collect_dependent_required(schema) == {
        "namespace": ["name", "runId"],
        "name": ["namespace"],
    }


@pytest.fixture
def sample_specs():
    with tempfile.TemporaryDirectory() as tmp_dir, tempfile.TemporaryDirectory() as facet_tmp_dir:
        base_spec = pathlib.Path(tmp_dir) / "OpenLineage.json"
        facet_spec = pathlib.Path(facet_tmp_dir) / "TestFacet.json"

        base_spec_content = {
            "$id": "https://openlineage.io/spec/1-0-0/OpenLineage.json",
            "$defs": {"RunFacet": {"type": "object"}},
        }

        facet_spec_content = {
            "$id": "https://openlineage.io/spec/facets/1-0-0/TestFacet.json",
            "$defs": {"TestFacet": {"type": "object"}},
        }

        base_spec.write_text(json.dumps(base_spec_content))
        facet_spec.write_text(json.dumps(facet_spec_content))

        yield base_spec, facet_spec


def test_load_specs(sample_specs) -> None:
    base_spec, facet_spec = sample_specs
    facet_dir = facet_spec.parent

    # Test with directory of facets
    locations = load_specs(base_spec, facet_dir)
    assert len(locations) == 2  # noqa: PLR2004
    assert locations[0] == base_spec.resolve()
    assert locations[1] == facet_spec

    # Test with single facet file
    locations = load_specs(base_spec, facet_spec)
    assert len(locations) == 2  # noqa: PLR2004
    assert locations[0] == base_spec.resolve()
    assert locations[1] == facet_spec

    assert "OpenLineage.json" in BASE_IDS
    assert "TestFacet.json" in BASE_IDS
    assert "RunFacet" in SCHEMA_URLS
    assert "TestFacet" in SCHEMA_URLS


def test_separate_imports() -> None:
    code = """import os
import sys
from typing import Dict, List

class MyClass:
    def __init__(self):
        pass

def my_function():
    return True
"""
    imports, rest = separate_imports(code)
    assert imports == "import os\nimport sys\nfrom typing import Dict, List"
    assert "class MyClass:" in rest
    assert "def my_function():" in rest


@mock.patch("openlineage.client.generator.base.tempfile.NamedTemporaryFile")
@mock.patch("openlineage.client.generator.base.subprocess.Popen")
@mock.patch("openlineage.client.generator.base.os.rename")
def test_format_and_save_output(mock_rename, mock_popen, mock_tempfile, tmp_path) -> None:
    from openlineage.client.generator.base import format_and_save_output

    mock_file = mock.MagicMock()
    mock_tempfile.return_value.__enter__.return_value = mock_file

    mock_process = mock.MagicMock()
    mock_process.returncode = 0
    mock_popen.return_value.__enter__.return_value = mock_process

    output_location = tmp_path / "test_output.py"

    format_and_save_output("from .OpenLineage import RunEvent", output_location)

    mock_file.write.assert_any_call("from openlineage.client.generated.base import RunEvent")

    # Check rename was called
    mock_rename.assert_called_once()


def test_parse_and_generate_resolves_base_spec_refs(tmp_path) -> None:
    SCHEMA_URLS.clear()
    BASE_IDS.clear()
    DEPENDENT_REQUIRED.clear()

    base_spec = tmp_path / "OpenLineage.json"
    facets_dir = tmp_path / "facets"
    facets_dir.mkdir()
    facet_spec = facets_dir / "ExampleRunFacet.json"

    base_spec.write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
                "$defs": {
                    "RunFacet": {
                        "type": "object",
                        "properties": {
                            "_producer": {"type": "string", "format": "uri"},
                            "_schemaURL": {"type": "string", "format": "uri"},
                        },
                        "required": ["_producer", "_schemaURL"],
                    }
                },
            }
        )
    )
    facet_spec.write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": "https://openlineage.io/spec/facets/1-0-0/ExampleRunFacet.json",
                "$defs": {
                    "ExampleRunFacet": {
                        "allOf": [
                            {"$ref": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunFacet"},
                            {
                                "type": "object",
                                "properties": {"value": {"type": "string"}},
                                "required": ["value"],
                            },
                        ]
                    }
                },
            }
        )
    )

    locations = load_specs(base_spec, facets_dir)
    results = parse_and_generate(locations)

    assert ("OpenLineage.py",) in results
    assert ("ExampleRunFacet.py",) in results
    facet_body = results[("ExampleRunFacet.py",)].body
    assert "from .OpenLineage import RunFacet" in facet_body
    assert "class ExampleRunFacet(RunFacet):" in facet_body


def test_parse_and_generate_redactions_by_module_handles_colliding_models(tmp_path) -> None:
    from datamodel_code_generator.model.base import ALL_MODEL

    SCHEMA_URLS.clear()
    BASE_IDS.clear()
    DEPENDENT_REQUIRED.clear()

    base_spec = tmp_path / "OpenLineage.json"
    facets_dir = tmp_path / "facets"
    facets_dir.mkdir()
    parent_spec = facets_dir / "ParentRunFacet.json"

    base_spec.write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
                "$defs": {
                    "RunFacet": {
                        "type": "object",
                        "properties": {
                            "_producer": {"type": "string", "format": "uri"},
                            "_schemaURL": {"type": "string", "format": "uri"},
                        },
                        "required": ["_producer", "_schemaURL"],
                    },
                    "Job": {
                        "type": "object",
                        "properties": {
                            "namespace": {"type": "string"},
                            "name": {"type": "string"},
                        },
                        "required": ["namespace", "name"],
                    },
                    "Run": {
                        "type": "object",
                        "properties": {"runId": {"type": "string"}},
                        "required": ["runId"],
                    },
                },
            }
        )
    )
    parent_spec.write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": "https://openlineage.io/spec/facets/1-0-1/ParentRunFacet.json",
                "$defs": {
                    "ParentRunFacet": {
                        "allOf": [
                            {"$ref": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunFacet"},
                            {
                                "type": "object",
                                "properties": {
                                    "job": {
                                        "type": "object",
                                        "properties": {
                                            "namespace": {"type": "string"},
                                            "name": {"type": "string"},
                                        },
                                        "required": ["namespace", "name"],
                                    },
                                    "run": {
                                        "type": "object",
                                        "properties": {"runId": {"type": "string"}},
                                        "required": ["runId"],
                                    },
                                    "root": {
                                        "type": "object",
                                        "properties": {"label": {"type": "string"}},
                                    },
                                },
                                "required": ["job", "run"],
                            },
                        ]
                    }
                },
            }
        )
    )

    locations = load_specs(base_spec, facets_dir)
    extra_template_data = {
        ALL_MODEL: {
            "redactions_by_module": {
                "base": {"Job": ["namespace"], "Run": []},
                "parent_run": {
                    "Job": ["namespace", "name"],
                    "Run": ["runId"],
                    "ParentRunFacet": [],
                    "Root": [],
                },
            }
        }
    }

    results = parse_and_generate(locations, extra_template_data)
    base_body = results[("OpenLineage.py",)].body
    parent_body = results[("ParentRunFacet.py",)].body

    assert "_skip_redact: ClassVar[list[str]] = ['namespace']" in base_body
    assert "_skip_redact: ClassVar[list[str]] = ['namespace', 'name']" in parent_body
    assert "_skip_redact: ClassVar[list[str]] = ['runId']" in parent_body
    assert "_additional_skip_redact" not in parent_body
    assert "class Root(RedactMixin):" in parent_body
    assert (
        "_skip_redact"
        not in parent_body.split("class Root(RedactMixin):", maxsplit=1)[1].split("\n\n", maxsplit=1)[0]
    )

    # Without redaction config (e.g. ol-generate-code CLI), no _skip_redact is emitted.
    no_redact_results = parse_and_generate(locations)
    assert "_skip_redact" not in no_redact_results[("ParentRunFacet.py",)].body
    assert "_additional_skip_redact" not in no_redact_results[("ParentRunFacet.py",)].body


def test_generated_classes_match_redact_fields_config() -> None:
    import importlib

    import yaml

    redact_fields_path = pathlib.Path(__file__).resolve().parents[2] / "redact_fields.yml"
    config = yaml.safe_load(redact_fields_path.read_text())

    mismatches: list[tuple[str, str, list[str], list[str] | None]] = []
    for module_entry in config:
        module_name = module_entry["module"]
        module = importlib.import_module(f"openlineage.client.generated.{module_name}")
        for class_entry in module_entry["classes"]:
            class_name = class_entry["class_name"]
            expected = class_entry["redact_fields"]
            cls = getattr(module, class_name, None)
            if not isinstance(cls, type):
                if expected:
                    mismatches.append((module_name, class_name, expected, None))
                continue
            actual = cls.__dict__.get("_skip_redact", cls.__dict__.get("_additional_skip_redact", []))
            if actual != expected:
                mismatches.append((module_name, class_name, expected, actual))

    assert not mismatches, f"redact_fields.yml does not match generated classes: {mismatches}"
