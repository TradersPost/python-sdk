"""The messages of a stream, typed.

Every message is a pydantic model. Decimals are strings, as in the REST API (``Decimal(quote.data.bid)`` when you want arithmetic). A field
this version does not know is kept (``message.model_extra``), and a message type it does not know, or one that does not read as its type,
arrives as :class:`Unknown` with the raw JSON, so a new server never breaks a running stream. Enums keep a value they do not know as the raw
string, like the enums of the REST models.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Annotated, Any, Dict, List, Optional, Union

from pydantic import BaseModel, ConfigDict, ValidationError, WrapValidator, field_validator, Field
from pydantic_core.core_schema import ValidationInfo

from traderspost._enums import tolerant
from traderspost.models import (
    AssetClass,
    OptionType,
    OrderClass,
    OrderInstruction,
    OrderSide,
    OrderType,
    PositionSide,
    QuoteStatus,
    StreamChannel,
    TickerAssetClass,
    TimeInForce,
    TradingMode,
)

__all__ = [
    "AccessChanged",
    "AccessRemoved",
    "AccountStatus",
    "ErrorMessage",
    "FailureReason",
    "Fill",
    "Goodbye",
    "Hello",
    "Message",
    "Modified",
    "OrderEvent",
    "OrderUpdate",
    "Pong",
    "PositionUpdate",
    "Quote",
    "QuoteUpdate",
    "Reauthorized",
    "Reconnecting",
    "Snapshot",
    "SourceStatus",
    "StreamAccount",
    "StreamLimits",
    "StreamOrder",
    "StreamPosition",
    "StreamSource",
    "StreamState",
    "Subscribed",
    "SubscribedAccount",
    "Unknown",
    "Unsubscribed",
    "parse_message",
]


@tolerant
class StreamState(str, Enum):
    """The state of an upstream connection of the stream."""

    CONNECTING = "connecting"
    OPEN = "open"
    RECONNECTING = "reconnecting"
    CLOSED = "closed"


@tolerant
class FailureReason(str, Enum):
    """Why an account or a source is not ``open``."""

    AUTH_FAILED = "auth_failed"
    CONNECTION_LIMIT = "connection_limit"
    INSUFFICIENT_SUBSCRIPTION = "insufficient_subscription"
    SYMBOL_LIMIT = "symbol_limit"
    MISCONFIGURED = "misconfigured"
    INVALID_MESSAGE = "invalid_message"
    UPSTREAM = "upstream"
    SESSION_UNAVAILABLE = "session_unavailable"
    ACCESS_REVOKED = "access_revoked"


@tolerant
class OrderEvent(str, Enum):
    """What happened to an order."""

    CREATED = "created"
    UPDATED = "updated"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCELED = "canceled"
    REJECTED = "rejected"
    EXPIRED = "expired"
    REPLACED = "replaced"


class _Model(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)


class StreamLimits(_Model):
    max_subscriptions: int
    max_symbols: int
    max_message_bytes: int


class StreamAccount(_Model):
    """An account the credential may stream, with the channels it may receive from it."""

    connection_account_id: str
    mode: TradingMode
    broker_slug: str
    platform_broker_slug: str
    channels: List[StreamChannel]


class StreamSource(_Model):
    """A market data feed of TradersPost, with the channels you may take from it."""

    source: str
    channels: List[StreamChannel]


def _readable(value: Any, handler: Any) -> Any:
    try:
        return handler(value)
    except ValidationError:
        return None


# When a session ends: ``None`` when the gateway said nothing readable, so the rest of the message is still read.
_Expiry = Annotated[Optional[datetime], WrapValidator(_readable)]


class Hello(_Model):
    """The first message of a socket. ``expires_at`` is when its session ends unless it is renewed (the stream does that for you)."""

    type: str = "hello"
    ts: Optional[datetime] = None
    protocol: str
    session_id: str
    expires_at: _Expiry = None
    heartbeat_interval_ms: int
    limits: StreamLimits
    accounts: List[StreamAccount]
    sources: List[StreamSource] = []


class SubscribedAccount(_Model):
    connection_account_id: str
    mode: TradingMode
    broker_slug: str
    platform_broker_slug: str
    state: str
    reason: Optional[FailureReason] = None


class RejectedSymbol(_Model):
    symbol: str
    code: str


class Subscribed(_Model):
    """The answer to a subscription. Keep ``subscription_id``: the stream uses it to unsubscribe and resync."""

    type: str = "subscribed"
    ts: Optional[datetime] = None
    id: Optional[str] = None
    subscription_id: str
    channels: List[StreamChannel] = []
    accounts: List[SubscribedAccount] = []
    rejected_symbols: List[RejectedSymbol] = []
    min_interval_ms: Optional[int] = None


class Unsubscribed(_Model):
    type: str = "unsubscribed"
    ts: Optional[datetime] = None
    id: Optional[str] = None
    subscription_id: str


class Modified(_Model):
    type: str = "modified"
    ts: Optional[datetime] = None
    id: Optional[str] = None
    subscription_id: str
    rejected_symbols: List[RejectedSymbol] = []
    accounts: List[SubscribedAccount] = []


class Reauthorized(_Model):
    """The session was renewed. The stream does this by itself before ``expires_at``."""

    type: str = "reauthorized"
    ts: Optional[datetime] = None
    id: Optional[str] = None
    expires_at: _Expiry = None


class Pong(_Model):
    type: str = "pong"
    ts: Optional[datetime] = None
    id: Optional[str] = None


class Quote(_Model):
    """A quote. ``bid``, ``ask``, ``last`` and ``mark`` are decimal strings, ``None`` when the broker sent none."""

    symbol: str
    asset_class: TickerAssetClass
    bid: Optional[str] = None
    ask: Optional[str] = None
    last: Optional[str] = None
    mark: Optional[str] = None
    quoted_at: Optional[datetime] = None
    status: QuoteStatus
    source: Optional[str] = None


class QuoteSource(_Model):
    """Where a quote came from: an account (``connection_account_id``...) or a market data source (``source``)."""

    connection_account_id: Optional[str] = None
    mode: Optional[TradingMode] = None
    broker_slug: Optional[str] = None
    platform_broker_slug: Optional[str] = None
    source: Optional[str] = None


class QuoteUpdate(_Model):
    """The latest quote of a symbol, on the market endpoint."""

    type: str = "quote"
    ts: Optional[datetime] = None
    subscriptions: List[str] = []
    source: QuoteSource
    data: Quote


class Fill(_Model):
    execution_id: Optional[str] = None
    quantity: str
    price: str


class StreamOrder(_Model):
    """An order, as REST shows it. Decimals and times are strings."""

    id: Optional[str] = None
    symbol: str
    asset_class: Optional[AssetClass] = None
    side: Optional[OrderSide] = None
    instruction: Optional[OrderInstruction] = None
    type: Optional[OrderType] = None
    status: str = ""
    quantity: str = "0"
    filled_quantity: str = "0"
    notional: Optional[str] = None
    estimated_quantity: Optional[str] = None
    limit_price: Optional[str] = None
    stop_price: Optional[str] = None
    trail_price: Optional[str] = None
    trail_percent: Optional[str] = None
    time_in_force: Optional[TimeInForce] = None
    good_until_date: Optional[str] = None
    extended_hours: Optional[bool] = None
    client_order_id: Optional[str] = None
    order_class: Optional[OrderClass] = None
    underlying_symbol: Optional[str] = None
    strike_price: Optional[str] = None
    option_type: Optional[OptionType] = None
    expiration_date: Optional[str] = None
    average_fill_price: Optional[str] = None
    fees: Optional[str] = None
    fee_currency: Optional[str] = None
    reject_reason: Optional[str] = None
    parent_order_id: Optional[str] = None
    replaces: Optional[str] = None
    replaced_by: Optional[str] = None
    created_at: Optional[str] = None
    submitted_at: Optional[str] = None
    filled_at: Optional[str] = None
    expired_at: Optional[str] = None
    canceled_at: Optional[str] = None
    failed_at: Optional[str] = None
    replaced_at: Optional[str] = None
    legs: List[Dict[str, Any]] = []


class StreamPosition(_Model):
    symbol: str
    asset_class: Optional[AssetClass] = None
    side: Optional[PositionSide] = None
    quantity: str
    average_entry_price: Optional[str] = None
    current_price: Optional[str] = None
    unrealized_pl: Optional[str] = None
    market_value: Optional[str] = None
    underlying_symbol: Optional[str] = None
    strike_price: Optional[str] = None
    option_type: Optional[OptionType] = None
    expiration_date: Optional[str] = None


class PositionChange(_Model):
    symbol: str
    asset_class: Optional[str] = None
    side: Optional[str] = None
    quantity: str
    closed: bool = False
    average_entry_price: Optional[str] = None


class _Account(_Model):
    connection_account_id: str
    mode: TradingMode
    broker_slug: str
    platform_broker_slug: str


class OrderUpdate(_Account):
    """The complete order after a change, on the trading endpoint. ``seq`` rises by one for each account; a gap means you missed something."""

    type: str = "order"
    ts: Optional[datetime] = None
    subscriptions: List[str] = []
    stream: str = "orders"
    seq: int
    event: OrderEvent
    data: StreamOrder
    fill: Optional[Fill] = None


class PositionUpdate(_Account):
    """A change to one position (``data.closed`` when it was closed), on the trading endpoint."""

    type: str = "position"
    ts: Optional[datetime] = None
    subscriptions: List[str] = []
    stream: str = "positions"
    seq: int
    data: PositionChange


class Snapshot(_Account):
    """The full state of an ``orders`` or ``positions`` stream of one account. Replace what you hold; it is whole when ``parts`` have arrived."""

    type: str = "snapshot"
    ts: Optional[datetime] = None
    subscription_id: str
    stream: str
    seq: int
    as_of: datetime
    reason: str
    part: int
    parts: int
    data: List[Union[StreamOrder, StreamPosition]]

    @field_validator("data", mode="before")
    @classmethod
    def _items(cls, value: Any, info: ValidationInfo) -> Any:
        model = StreamOrder if info.data.get("stream") == "orders" else StreamPosition

        return [model.model_validate(item) for item in value] if isinstance(value, list) else value


class AccountStatus(_Account):
    """One broker's connection of a channel is ``open``, ``reconnecting`` or ``closed``. It never closes your socket."""

    type: str = "account.status"
    ts: Optional[datetime] = None
    channel: StreamChannel
    state: StreamState
    reason: Optional[FailureReason] = None
    since: Optional[datetime] = None


class SourceStatus(_Model):
    type: str = "source.status"
    ts: Optional[datetime] = None
    source: str
    channel: StreamChannel
    state: StreamState
    reason: Optional[FailureReason] = None
    since: Optional[datetime] = None


class AccessRemoved(_Model):
    connection_account_id: str
    mode: TradingMode
    reason: str


class AccessChanged(_Model):
    """The accounts the credential may stream changed. ``grant_version`` is for equality only."""

    type: str = "access.changed"
    ts: Optional[datetime] = None
    added: List[StreamAccount] = []
    removed: List[AccessRemoved] = []
    grant_version: int


class Goodbye(_Model):
    """The server is closing. The stream waits ``reconnect_after_ms`` (and a jitter) before it reconnects, when the server says."""

    type: str = "goodbye"
    ts: Optional[datetime] = None
    reason: str
    reconnect_after_ms: Optional[int] = None


class ErrorDetail(_Model):
    field: str
    message: str


class ErrorMessage(_Model):
    """A command was refused. Branch on ``code``, not on ``message``. The socket stays open."""

    type: str = "error"
    ts: Optional[datetime] = None
    id: Optional[str] = None
    code: str
    message: str = ""
    errors: List[ErrorDetail] = []


class Reconnecting(BaseModel):
    """Made by the stream itself, not sent by the server: the socket ended and the stream will connect again after ``delay`` seconds.

    What you hold from the socket that ended is stale: the new connection starts with new snapshots.

    ``close_code`` is the WebSocket close code of the socket that ended: ``1006`` when it ended without one (the connection was lost), and
    ``None`` when there was no socket (the session could not be opened or the handshake was refused: ``cause`` says which).

    ``error`` is what was raised when the session or the connection could not be opened, with its own cause (a token provider that
    failed is the ``__cause__`` of a ``ConfigurationError``); ``None`` for a socket that was closed.
    """

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    type: str = "reconnecting"
    attempt: int
    delay: float
    close_code: Optional[int] = None
    cause: str = ""
    error: Optional[BaseException] = Field(default=None, exclude=True)


class Unknown(BaseModel):
    """A message this version does not know (or one that did not read as its type). ``raw`` is the JSON as it came."""

    model_config = ConfigDict(frozen=True)

    type: str
    raw: Dict[str, Any]


Message = Union[
    Hello,
    Subscribed,
    Unsubscribed,
    Modified,
    Reauthorized,
    Pong,
    QuoteUpdate,
    OrderUpdate,
    PositionUpdate,
    Snapshot,
    AccountStatus,
    SourceStatus,
    AccessChanged,
    Goodbye,
    ErrorMessage,
    Reconnecting,
    Unknown,
]

_TYPES: Dict[str, type[_Model]] = {
    "hello": Hello,
    "subscribed": Subscribed,
    "unsubscribed": Unsubscribed,
    "modified": Modified,
    "reauthorized": Reauthorized,
    "pong": Pong,
    "quote": QuoteUpdate,
    "order": OrderUpdate,
    "position": PositionUpdate,
    "snapshot": Snapshot,
    "account.status": AccountStatus,
    "source.status": SourceStatus,
    "access.changed": AccessChanged,
    "goodbye": Goodbye,
    "error": ErrorMessage,
}


def parse_message(raw: Dict[str, Any]) -> Message:
    """The typed message of a JSON object; :class:`Unknown` when the type is not known or the message does not read as its type."""
    kind = raw.get("type")
    model = _TYPES.get(kind) if isinstance(kind, str) else None

    if model is None:
        return Unknown(type=str(kind), raw=raw)

    try:
        return model.model_validate(raw)  # type: ignore[return-value]
    except ValidationError:
        return Unknown(type=str(kind), raw=raw)
