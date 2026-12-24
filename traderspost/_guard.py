"""Turns the errors pydantic raises for a bad argument into SDK errors that say what is wrong in the caller's words."""

from __future__ import annotations

from contextvars import ContextVar, Token
from types import TracebackType
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union, overload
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
        # Always set, also to nothing: a call made from ``on_response`` starts inside the outer call's context and must not take its options.
        self._token = AT_BROKER.set(self._at_broker)
        self._options_token = CALL_OPTIONS.set(self._options)
        return None

    def __exit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException], traceback: Optional[TracebackType]) -> None:
        assert self._token is not None and self._options_token is not None
        AT_BROKER.reset(self._token)
        CALL_OPTIONS.reset(self._options_token)

        if not isinstance(exc, ValidationError):
            return None

        if "Api." in exc.title:
            raise invalid_argument(exc, self._renames) from None

        raise TradersPostError("The API answered with a body this SDK could not read: " + _summary(exc, {})) from None


def names(value: Any, field: str) -> Optional[Tuple[Any, ...]]:
    """The one reading of an argument that takes names: a string is one name (never its letters), anything else a list of them. An empty
    name is refused, as are bytes and whatever is not a string."""
    if value is None:
        return None

    items: Tuple[Any, ...] = (value,) if isinstance(value, str) else ()

    if not items:
        try:
            if isinstance(value, (bytes, bytearray, Mapping)):
                raise TypeError
            items = tuple(value)
        except TypeError:
            raise _not_names(field, "Input should be a string or a list of strings") from None

    if not all(isinstance(item, str) and item.strip() for item in items):
        raise _not_names(field, "Every name should be a string that is not empty")

    return items


def _not_names(field: str, why: str) -> InvalidArgumentError:
    return InvalidArgumentError(f"{field}: {why}", errors=[FieldIssue(field, why)])


@overload
def csv(value: Union[str, Sequence[str]], field: str = ...) -> str: ...


@overload
def csv(value: None, field: str = ...) -> None: ...


def csv(value: Union[str, Sequence[str], None], field: str = "filter") -> Optional[str]:
    """A list filter as the comma separated string the API reads; a string is passed as it is. One that names nothing is refused here:
    the API answers 422 to an empty filter, never reading it as every order."""
    items = names(value, field)

    if items is None:
        return None

    joined = ",".join(items)

    if not any(part.strip() for part in joined.split(",")):
        raise _not_names(field, "It names nothing: name at least one, or leave an optional filter out to mean all")

    return joined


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
