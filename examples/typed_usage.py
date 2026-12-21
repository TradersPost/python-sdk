"""A usage file that CI type-checks in strict mode (``mypy``): the sync client hints ``Iterator`` and the async client ``AsyncIterator``,
a model is imported from ``traderspost.models``, a stream message is narrowed with ``isinstance``. Nothing here runs against the API."""

from decimal import Decimal
from typing import AsyncIterator, Iterator, List
from uuid import UUID

from typing_extensions import assert_type

from traderspost import AsyncClient, Client, InvalidArgumentError, TradersPostError
from traderspost.models import CreateOrderInput, OrderSide, OrderType, StopLossLegInput, Strategy
from traderspost.stream_messages import QuoteUpdate, Reconnecting
from traderspost.streaming import Subscription


def sync_names(client: Client) -> List[str]:
    strategies = client.strategies.list_all(owned=True)
    assert_type(strategies, Iterator[Strategy])

    return [strategy.name for strategy in strategies]


async def async_names(client: AsyncClient) -> List[str]:
    strategies = client.strategies.list_all(owned=True)
    assert_type(strategies, AsyncIterator[Strategy])
    first = await client.strategies.get(UUID(int=1))
    assert_type(first, Strategy)

    return [strategy.name async for strategy in strategies]


def ids(client: Client, strategy: Strategy) -> Strategy:
    """A record id is the string a model holds, or a ``uuid.UUID``: a model's own ``id`` goes straight back."""
    client.strategies.get(strategy.id)

    return client.strategies.get(UUID(strategy.id))


def decimal_order() -> CreateOrderInput:
    """A decimal field of a model you build takes a ``Decimal`` or an ``int`` as well as a ``str``, with no cast and no ``type: ignore``."""
    stop = StopLossLegInput(stop_price=Decimal("9.5"))

    return CreateOrderInput(symbol="AAPL", side=OrderSide.BUY, order_type=OrderType.LIMIT, quantity=Decimal("10"), limit_price=2, stop_loss=stop)


def build_order() -> CreateOrderInput:
    try:
        return CreateOrderInput(symbol="AAPL", side=OrderSide.BUY, order_type=OrderType.MARKET, quantity="1")
    except TradersPostError as error:  # a model built with an invalid value raises InvalidArgumentError, a TradersPostError
        assert isinstance(error, InvalidArgumentError)
        raise


async def watch(client: AsyncClient) -> None:
    async with client.stream("market", Subscription.quotes(["AAPL"])) as stream:
        await stream.subscribe(channel="quotes", symbols=["MSFT"])
        assert_type(await stream.subscribe(Subscription.quotes(["SPY"])), Subscription)

        async for message in stream:
            if isinstance(message, QuoteUpdate):
                print(message.data.symbol, message.data.bid)
            elif isinstance(message, Reconnecting):
                assert_type(message.close_code, "int | None")
