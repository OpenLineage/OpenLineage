# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
import subprocess
import sys
import uuid
from datetime import date, datetime, timezone
from typing import Any

import attr
import pytest
from openlineage.client.facet import BaseFacet
from openlineage.client.run import Job, Run, RunEvent, RunState
from openlineage.client.serde import Serde


@attr.s
class CustomFacet(BaseFacet):
    generated_at: datetime = attr.ib()  # noqa: RUF012
    generated_on: date = attr.ib()
    run_uuid: uuid.UUID = attr.ib()
    unknown: Any = attr.ib()

    @staticmethod
    def _get_schema() -> str:
        return "https://example.com/schema.json"


def make_event() -> RunEvent:
    facet = CustomFacet(
        generated_at=datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc),
        generated_on=date(2026, 9, 10),
        run_uuid=uuid.UUID("0d6512eb-2f76-4e3b-95ab-90692cc8e18f"),
        unknown=object(),
    )
    run = Run(runId="0d6512eb-2f76-4e3b-95ab-90692cc8e18f", facets={"custom": facet})
    return RunEvent(
        eventType=RunState.START,
        eventTime="2026-09-10T12:00:00Z",
        run=run,
        job=Job(namespace="test", name="job"),
        producer="https://example.com/producer",
    )


def test_datetime_facet_field_is_serialized_as_isoformat() -> None:
    wire = json.loads(Serde.to_json(make_event()))
    facet = wire["run"]["facets"]["custom"]
    assert facet["generated_at"] == "2026-09-10T12:00:00+00:00"


def test_date_facet_field_is_serialized_as_isoformat() -> None:
    wire = json.loads(Serde.to_json(make_event()))
    facet = wire["run"]["facets"]["custom"]
    assert facet["generated_on"] == "2026-09-10"


def test_uuid_facet_field_is_serialized_as_string() -> None:
    wire = json.loads(Serde.to_json(make_event()))
    facet = wire["run"]["facets"]["custom"]
    assert facet["run_uuid"] == "0d6512eb-2f76-4e3b-95ab-90692cc8e18f"


def test_unknown_type_still_uses_placeholder() -> None:
    wire = json.loads(Serde.to_json(make_event()))
    facet = wire["run"]["facets"]["custom"]
    assert facet["unknown"] == "<<non-serializable: object>>"


def test_nested_types_inside_lists_and_dicts() -> None:
    obj = {"items": [datetime(2026, 9, 10, 12, 0), {"when": date(2026, 9, 10)}], "skip": None}
    assert Serde.to_dict(obj) == {
        "items": ["2026-09-10T12:00:00", {"when": "2026-09-10"}],
    }


def test_to_dict_converts_well_known_types() -> None:
    obj = {"when": datetime(2026, 9, 10, 12, 0), "id": uuid.UUID("0d6512eb-2f76-4e3b-95ab-90692cc8e18f")}
    assert Serde.to_dict(obj) == {
        "when": "2026-09-10T12:00:00",
        "id": "0d6512eb-2f76-4e3b-95ab-90692cc8e18f",
    }


@pytest.mark.parametrize(
    "value",
    [
        datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc),
        datetime(2026, 9, 10, 12, 0, 30, 250000),
        date(2026, 9, 10),
    ],
)
def test_roundtrip_through_json(value: datetime | date) -> None:
    wire = json.dumps(Serde.to_dict({"v": value}))
    assert json.loads(wire)["v"] == value.isoformat()


def test_decimal_facet_values_are_serialized_as_numbers() -> None:
    from decimal import Decimal

    obj = {"sum": Decimal("1234.50"), "count": Decimal("42"), "nested": [Decimal("1.5")]}
    assert Serde.to_dict(obj) == {"sum": 1234.5, "count": 42, "nested": [1.5]}
    wire = json.loads(Serde.to_json(obj))
    assert wire == {"sum": 1234.5, "count": 42, "nested": [1.5]}


def test_non_finite_decimal_keeps_placeholder() -> None:
    from decimal import Decimal

    wire = json.loads(Serde.to_json({"v": Decimal("NaN"), "w": Decimal("Infinity"), "x": Decimal("1E+9999")}))
    assert wire == {
        "v": "<<non-serializable: Decimal>>",
        "w": "<<non-serializable: Decimal>>",
        "x": "<<non-serializable: Decimal>>",
    }


def test_integral_decimal_too_large_for_float_keeps_placeholder() -> None:
    from decimal import Decimal

    wire = json.loads(Serde.to_json({"v": Decimal("1E+309"), "w": Decimal("-1E+309")}))
    assert wire == {"v": "<<non-serializable: Decimal>>", "w": "<<non-serializable: Decimal>>"}
    assert Serde.to_dict({"v": Decimal("1E+308")}) == {"v": 10**308}


def test_numpy_scalars_are_serialized_as_numbers() -> None:
    class int32(int):
        pass

    class bool_(int):
        pass

    class float32(float):
        pass

    for cls in (int32, bool_, float32):
        cls.__module__ = "numpy"

    obj = {"a": int32(3), "b": bool_(1), "c": float32(1.5)}
    assert Serde.to_dict(obj) == {"a": 3, "b": True, "c": 1.5}
    assert type(Serde.to_dict(obj)["b"]) is bool


def test_non_numpy_int64_named_class_is_not_coerced() -> None:
    class int64(int):
        pass

    int64.__module__ = "myapp"
    result = Serde.to_dict({"v": int64(5)})["v"]
    assert type(result) is int64


def test_real_numpy_scalars_roundtrip() -> None:
    np = pytest.importorskip("numpy")
    obj = {
        "b": np.bool_(True),
        "i": np.int32(3),
        "u": np.uint64(4),
        "f": np.float32(1.5),
        "h": np.float16(2.5),
        "ll": np.longlong(6),
        "ull": np.ulonglong(7),
    }
    assert json.loads(Serde.to_json(obj)) == {
        "b": True,
        "i": 3,
        "u": 4,
        "f": 1.5,
        "h": 2.5,
        "ll": 6,
        "ull": 7,
    }


def test_numpy_prefix_module_is_not_coerced() -> None:
    class int32(int):
        pass

    int32.__module__ = "numpy_evil"
    result = Serde.to_dict({"v": int32(5)})["v"]
    assert type(result) is int32


def test_client_does_not_import_numpy() -> None:
    code = "import sys, openlineage.client.serde; sys.exit('numpy' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0
