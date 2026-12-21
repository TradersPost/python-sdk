"""Turns the errors pydantic raises for a bad argument into SDK errors that say what is wrong in the caller's words."""

from __future__ import annotations

from contextvars import ContextVar, Token
from types import TracebackType
from typing import Any, Dict, List, Optional, Sequence, Union, overload
from uuid import UUID

from pydantic import ValidationError

from traderspost._options import CALL_OPTIONS, CallOptions, call_options
from traderspost.exceptions import FieldIssue, InvalidArgumentError, TradersPostError


# Whether the call being made acts at a broker: error.retryable (an advisory hint) is then true only when it cannot have reached it.
AT_BROKER: ContextVar[bool] = ContextVar("traderspost_at_broker", default=False)


def _where(location: tuple[int | str, ...], renames: Dict[str, str]) -> str:
    name = renames.get(str(location[0]), str(location[0])) if location else "request"
    rest = "".join(f"[{part}]" if isinstance(part, int) else f".{part}" for part in location[1:])

    return name + rest


def _issues(error: ValidationError, renames: Dict[str, str]) -> List[FieldIssue]:
    return [FieldIssue(_where(item["loc"], renames), item["msg"]) for item in error.errors(include_url=False, include_input=False, include_context=False)]


def _summary(error: ValidationError, renames: Dict[str, str]) -> str:
    return "; ".join(f"{issue.field}: {issue.message}" for issue in _issues(error, renames))


def invalid_argument(error: ValidationError, renames: Optional[Dict[str, str]] = None, what: Optional[str] = None) -> InvalidArgumentError:
    """The :class:`InvalidArgumentError` for what pydantic refused: ``errors`` lists each field (``field``, ``message``) as a 422 does."""
    issues = _issues(error, renames or {})
    summary = "; ".join(f"{issue.field}: {issue.message}" for issue in issues)

    return InvalidArgumentError(f"{what} is not valid: {summary}" if what else summary, errors=issues)


class arguments:  # noqa: N801 (used as `with arguments(...)`)
    """``with arguments({"id": "strategy_id"}):`` around a generated call: a bad argument raises :class:`InvalidArgumentError`, an answer
    the SDK cannot read raises :class:`TradersPostError`; ``renames`` maps the generated parameter names to the public ones."""

    def __init__(self, renames: Optional[Dict[str, str]] = None, at_broker: bool = False, *, timeout: Any = None, headers: Any = None, on_response: Any = None) -> None:
        self._renames = renames or {}
        self._at_broker = at_broker
        self._options: Optional[CallOptions] = call_options(timeout, headers, on_response)  # a bad option raises before anything is sent
        self._token: Optional[Token[bool]] = None
        self._options_token: Optional[Token[Optional[CallOptions]]] = None

    def __enter__(self) -> None:
        self._token = AT_BROKER.set(True) if self._at_broker else None
        self._options_token = CALL_OPTIONS.set(self._options) if self._options is not None else None
        return None

    def __exit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException], traceback: Optional[TracebackType]) -> None:
        if self._token is not None:
            AT_BROKER.reset(self._token)

        if self._options_token is not None:
            CALL_OPTIONS.reset(self._options_token)

        if not isinstance(exc, ValidationError):
            return None

        if "Api." in exc.title:
            raise invalid_argument(exc, self._renames) from None

        raise TradersPostError("The API answered with a body this SDK could not read: " + _summary(exc, {})) from None


@overload
def csv(value: Union[str, Sequence[str]]) -> str: ...


@overload
def csv(value: None) -> None: ...


def csv(value: Union[str, Sequence[str], None]) -> Optional[str]:
    """A list of symbols as the comma separated string the API reads; a string is passed as it is."""
    if value is None or isinstance(value, str):
        return value

    return ",".join(value)


_NOT_A_UUID = "Input should be a valid UUID"


@overload
def uid(value: Union[str, UUID], name: str) -> UUID: ...


@overload
def uid(value: None, name: str) -> None: ...


@overload
def uid(value: Optional[Union[str, UUID]], name: str) -> Optional[UUID]: ...


def uid(value: Optional[Union[str, UUID]], name: str) -> Optional[UUID]:
    """A record id as the API reads it: the string a model holds (``order.id``) or a ``uuid.UUID``; sent lowercase and hyphenated.
    ``name`` is the parameter's public name, for the error."""
    if value is None or isinstance(value, UUID):
        return value

    try:
        return UUID(value)
    except (ValueError, TypeError, AttributeError):
        raise InvalidArgumentError(f"{name}: {_NOT_A_UUID}", errors=[FieldIssue(name, _NOT_A_UUID)]) from None
