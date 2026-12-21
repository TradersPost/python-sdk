"""Unknown enum values keep their raw value.

A value the server adds after this version was built (a new order status, a new broker kind) must neither fail the call nor become a
made-up member of the enum. A field typed with one of the enums reads as the enum member when the value is known, and as the plain
``str`` the server sent when it is not (``order.status == "future_status"``); either one is written back unchanged. Every member is a
``str`` as well, so comparing with the string works for both.

This uses the hook pydantic documents for a type that controls its own validation, ``__get_pydantic_core_schema__``: the schema of the
enum becomes "the enum, else a string". Nothing of the ``enum`` module is patched, so it behaves the same on every supported Python.
"""

from __future__ import annotations

import inspect
import typing
from enum import Enum
from typing import Any, Callable, Set, Type, TypeVar

from pydantic import BaseModel, GetCoreSchemaHandler
from pydantic_core import CoreSchema, SchemaValidator, core_schema

from traderspost._generated import models as _models
from traderspost._lazy import ARGUMENTS

E = TypeVar("E", bound=Type[Enum])


def _schema(cls: Type[Enum], source: Any, handler: GetCoreSchemaHandler) -> CoreSchema:
    """The enum's own schema first (a known value is the member), a string second (an unknown one stays as it came).

    That is for an answer. An argument of a call is checked by the enum alone, as an enum that keeps its unknown values would let a mistyped
    ``status="opne"`` through as a string: ``ARGUMENTS`` says which of the two is being read, when the value is, so the result does not depend
    on when a model or a method was built.
    """
    enum_schema = handler(source)
    strict = SchemaValidator(enum_schema)

    def validate(value: Any, tolerant_validator: Any) -> Any:
        if ARGUMENTS.get():
            return strict.validate_python(value)

        return tolerant_validator(value)

    return core_schema.no_info_wrap_validator_function(validate, core_schema.union_schema([enum_schema, core_schema.str_schema()], mode="left_to_right"))


def tolerant(enum: E) -> E:
    """Makes the string enum ``enum`` keep a value it does not know, wherever a pydantic model or call validates it."""
    enum.__get_pydantic_core_schema__ = classmethod(_schema)  # type: ignore[attr-defined]

    return enum


def _models_of(annotation: Any, found: Set[Type[BaseModel]]) -> None:
    if inspect.isclass(annotation) and issubclass(annotation, BaseModel):
        found.add(annotation)

        return

    for part in typing.get_args(annotation):
        _models_of(part, found)


def rebuild(models: Set[Type[BaseModel]], build: Callable[[Type[BaseModel]], None]) -> None:
    """Rebuilds each model after the models it holds, so that a nested model's new schema is the one it embeds."""
    done: Set[Type[BaseModel]] = set()

    def visit(model: Type[BaseModel]) -> None:
        if model in done or model not in models:  # a model that is not rebuilt is not built to rebuild another
            return

        done.add(model)
        inner: Set[Type[BaseModel]] = set()

        for field in model.model_fields.values():
            _models_of(field.annotation, inner)

        for dependency in inner:
            visit(dependency)

        build(model)

    for model in models:
        visit(model)


def install() -> None:
    """Makes every enum of the API keep unknown values, then rebuilds the generated models that hold one."""
    for obj in vars(_models).values():
        if inspect.isclass(obj) and issubclass(obj, Enum) and issubclass(obj, str):
            tolerant(obj)

    # Only a model that was built already holds the old schema: a model that waits for its first use is built with the tolerant enums.
    everything = {obj for obj in vars(_models).values() if inspect.isclass(obj) and issubclass(obj, BaseModel) and obj.__pydantic_complete__}

    def build(model: Type[BaseModel]) -> None:
        model.model_rebuild(force=True)

    rebuild(everything, build)


install()
