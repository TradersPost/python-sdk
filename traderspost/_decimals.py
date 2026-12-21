"""Decimals: strings out, native in.

An answer keeps every decimal as the string the API sent (nothing is lost). A model you build also takes a ``decimal.Decimal`` or an
``int`` for a decimal field: it is written as the exact plain decimal string (never scientific notation, never a float's rounding), so
``CreateOrderInput(quantity=Decimal("0.1") + Decimal("0.2"))`` sends ``"0.3"``. A ``float`` is refused, because it has already rounded.
Negative zero is written as zero.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict, Tuple, Type

from pydantic import BaseModel

from traderspost.exceptions import FieldIssue, InvalidArgumentError

_PATTERN = r"^-?[0-9]+(\.[0-9]+)?$"  # what the API reads as a decimal: the generated models check it with this regular expression


def decimal_fields(model: Type[BaseModel]) -> Tuple[str, ...]:
    """The fields of a generated model that hold a decimal: the ones its generated validator checks against the decimal pattern."""
    names: list[str] = []

    for decorator in model.__pydantic_decorators__.field_validators.values():
        try:
            decorator.func("not a number")
        except ValueError as refused:
            if _PATTERN in str(refused):
                names.extend(decorator.info.fields)
        except Exception:  # noqa: B902 - a validator that cannot be probed is not a decimal check
            continue

    return tuple(names)


def plain(value: Any, name: str, what: str = "") -> Any:
    """The exact plain decimal string of a ``Decimal`` or an ``int``; anything else (a string, ``None``) as it is."""
    if isinstance(value, bool):
        return value

    if isinstance(value, float):
        raise _refused(name, "a float has already rounded: pass a str, a Decimal or an int", what)

    if isinstance(value, int):
        return str(int(value))

    if isinstance(value, Decimal):
        if not value.is_finite():
            raise _refused(name, "a decimal must be finite", what)

        text = format(value, "f")

        return text[1:] if value == 0 and text.startswith("-") else text

    return value


def convert(data: Dict[str, Any], fields: Tuple[str, ...], what: str = "") -> None:
    """Replaces, in the keyword arguments of a model, the native decimals of its decimal fields by their strings."""
    for name in fields:
        if name in data:
            data[name] = plain(data[name], name, what)


def _refused(name: str, why: str, what: str) -> InvalidArgumentError:
    return InvalidArgumentError(f"{what} is not valid: {name}: {why}" if what else f"{name}: {why}", errors=[FieldIssue(name, why)])
