import asyncio

from traderspost import AsyncClient
from traderspost.stream_messages import QuoteUpdate, Reconnecting
from traderspost.streaming import Subscription


async def main() -> None:
    async with AsyncClient() as client:
        async with client.stream("market", Subscription.quotes(["AAPL", "BTC-USD"])) as stream:
            async for message in stream:
                if isinstance(message, QuoteUpdate):
                    print(message.data.symbol, message.data.bid, message.data.ask)
                elif isinstance(message, Reconnecting):
                    print("reconnecting in", round(message.delay, 1), "seconds")


asyncio.run(main())
