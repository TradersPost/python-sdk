"""``validate_call`` that builds its validator on the first call.

The generated API classes check each call's arguments with pydantic's ``validate_call``, which builds the validator, and so the schema of every
model the call names, when the module is imported: about two thirds of the time ``import traderspost`` took. This builds it on the first call of
a method instead; a call is checked exactly the same, and an unknown enum value is still refused in an argument (see :data:`ARGUMENTS`).
"""

from __future__ import annotations

import functools
import inspect
from contextvars import ContextVar
from typing import Any, Callable, TypeVar

from pydantic import validate_call as _validate_call

F = TypeVar("F", bound=Callable[..., Any])

ARGUMENTS: ContextVar[bool] = ContextVar("traderspost_arguments", default=False)
"""True while the arguments of a call are validated, and false while the call runs and its answer is read. The enums keep a value they do not
know when an answer is read (``_enums``), and refuse it when an argument is checked: a schema is built once and a model embeds the schema of the
enums it holds, so the one schema asks this."""


def validate_call(function: F) -> F:
    """``pydantic.validate_call(function)``, built when first called. Two threads calling together may each build it; the result is the same."""
    built: list[Callable[..., Any]] = []

    if inspect.iscoroutinefunction(function):

        @functools.wraps(function)
        async def body_async(*args: Any, **kwargs: Any) -> Any:
            token = ARGUMENTS.set(False)

            try:
                return await function(*args, **kwargs)
            finally:
                ARGUMENTS.reset(token)

        @functools.wraps(function)
        async def checked_async(*args: Any, **kwargs: Any) -> Any:
            if not built:
                built.append(_validate_call(body_async))

            token = ARGUMENTS.set(True)

            try:
                return await built[0](*args, **kwargs)
            finally:
                ARGUMENTS.reset(token)

        return checked_async  # type: ignore[return-value]

    @functools.wraps(function)
    def body(*args: Any, **kwargs: Any) -> Any:
        token = ARGUMENTS.set(False)

        try:
            return function(*args, **kwargs)
        finally:
            ARGUMENTS.reset(token)

    @functools.wraps(function)
    def checked(*args: Any, **kwargs: Any) -> Any:
        if not built:
            built.append(_validate_call(body))

        token = ARGUMENTS.set(True)

        try:
            return built[0](*args, **kwargs)
        finally:
            ARGUMENTS.reset(token)

    return checked  # type: ignore[return-value]
