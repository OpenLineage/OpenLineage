# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

DEMO_FLOW = Path(__file__).parents[1] / "examples" / "high_volume_flow.py"


def _load_demo_flow():
    spec = importlib.util.spec_from_file_location("high_volume_demo", DEMO_FLOW)
    if spec is None or spec.loader is None:
        message = f"Unable to load demo flow from {DEMO_FLOW}"
        raise RuntimeError(message)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_high_volume_flow_configuration_limits_batches():
    module = _load_demo_flow()

    with pytest.raises(ValueError, match="batch_size"):
        module.high_volume_flow.fn(100, 17, 0.5, 0.5)
    with pytest.raises(ValueError, match="task_count"):
        module.high_volume_flow.fn(0, 16, 0.5, 0.5)


def test_process_partition_attaches_input_and_output_datasets(monkeypatch):
    module = _load_demo_flow()
    artifacts = []
    monkeypatch.setattr(module, "create_table_artifact", lambda **kwargs: artifacts.append(kwargs))
    monkeypatch.setattr(
        module,
        "get_run_context",
        lambda: SimpleNamespace(task_run=SimpleNamespace(id="demo-run")),
    )
    monkeypatch.setattr(module.time, "sleep", lambda _seconds: None)

    result = module.process_partition.fn(3, 0.5)

    assert result
    assert [artifact["key"] for artifact in artifacts] == [
        "demo-input-demo-run-000003",
        "demo-output-demo-run-000003",
    ]
    assert [artifact["description"] for artifact in artifacts] == [
        "ol-dataset_input",
        "ol-dataset_output",
    ]
    assert [artifact["table"][0]["table"] for artifact in artifacts] == [
        "source_partitions",
        "processed_partitions",
    ]
