# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import datetime
import decimal
import json
import logging
import math
import uuid
from enum import Enum
from typing import Any, cast

import attr

log = logging.getLogger(__name__)


class Serde:
    @classmethod
    def remove_nulls_and_enums(cls, obj: Any) -> Any:
        if isinstance(obj, Enum):
            return obj.value
        # datetime, date and uuid have canonical string forms,
        # serialize them instead of the non-serializable placeholder
        if isinstance(obj, datetime.date):  # datetime.datetime subclasses date
            return obj.isoformat()
        if isinstance(obj, uuid.UUID):
            return str(obj)
        if isinstance(obj, dict):
            return dict(
                filter(
                    lambda x: x[1] is not None,
                    {k: cls.remove_nulls_and_enums(v) for k, v in obj.items()}.items(),
                ),
            )
        if isinstance(obj, list):
            return list(
                filter(
                    lambda x: x is not None and (not isinstance(x, dict) or x != {}),
                    [cls.remove_nulls_and_enums(v) for v in obj if v is not None],
                ),
            )

        if isinstance(obj, decimal.Decimal):
            return cls._decimal_to_number(obj)
        # Pandas can use numpy scalar objects, e.g. numpy.int64.
        # numpy is not a client dependency, so match on module and name.
        numpy_number = cls._numpy_scalar_to_number(obj)
        if numpy_number is not None:
            return numpy_number
        return obj

    @staticmethod
    def _decimal_to_number(obj: decimal.Decimal) -> int | float | decimal.Decimal:
        if not obj.is_finite():
            return obj
        number = float(obj)
        # float() of a huge Decimal is inf, which is not valid JSON;
        # check overflow before the integral branch so a huge integral
        # value keeps the placeholder instead of becoming a giant int
        if not math.isfinite(number):
            return obj
        if obj == obj.to_integral_value():
            return int(obj)
        return number

    @staticmethod
    def _numpy_scalar_to_number(obj: Any) -> Any:
        cls = type(obj)
        module = cls.__module__
        if not isinstance(module, str) or (module != "numpy" and not module.startswith("numpy.")):
            return None
        name = cls.__name__
        if name in {"bool", "bool_"}:  # numpy 2 renamed bool_ to bool
            return bool(obj)
        if name in {
            "int8",
            "int16",
            "int32",
            "int64",
            "uint8",
            "uint16",
            "uint32",
            "uint64",
            "longlong",
            "ulonglong",
        }:
            return int(obj)
        if name in {"float16", "float32", "float64"}:
            number = float(obj)
            return number if math.isfinite(number) else obj
        return None

    @classmethod
    def to_dict(cls, obj: Any) -> dict[Any, Any]:
        if not isinstance(obj, dict):
            obj = attr.asdict(obj)
        return cast("dict[Any, Any]", cls.remove_nulls_and_enums(obj))

    @classmethod
    def to_json(cls, obj: Any, **kwargs: Any) -> str:
        return json.dumps(
            cls.to_dict(obj),
            sort_keys=True,
            default=lambda o: f"<<non-serializable: {type(o).__qualname__}>>",
            **kwargs,
        )
