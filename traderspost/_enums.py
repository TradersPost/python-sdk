"""Unknown enum values pass through: a value the server sends that this version does not know is kept as it came (``order.status``
equals the raw string) instead of failing the call. The known values stay typed members."""

from __future__ import annotations

import inspect
from enum import Enum
from typing import Any

from pydantic import BaseModel

from traderspost._generated import models as _models


def _missing(cls: Any, value: Any) -> Any:
    if not isinstance(value, str):
        return None

    member = str.__new__(cls, value)
    member._name_ = value
    member._value_ = value
    cls._value2member_map_[value] = member

    return member


def install() -> None:
    """Teaches every generated enum to accept unknown values, then rebuilds the models that use them."""
    enums = [obj for obj in vars(_models).values() if inspect.isclass(obj) and issubclass(obj, Enum) and issubclass(obj, str)]

    for enum in enums:
        setattr(enum, "_missing_", classmethod(_missing))  # noqa: B010

    for obj in vars(_models).values():
        if inspect.isclass(obj) and issubclass(obj, BaseModel):
            obj.model_rebuild(force=True)


install()
