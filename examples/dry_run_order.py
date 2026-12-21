"""Lists your strategies, then previews an order (nothing is sent to the broker)."""

import os
from uuid import UUID

from traderspost import ApiError, Client, TradersPostError
from traderspost.models import CreateOrderInput, OrderSide, OrderType

client = Client()  # TRADERSPOST_TOKEN; pass base_url=... for another server

for strategy in client.strategies.list_all(owned=True):
    print(strategy.id, strategy.name)

account = os.environ.get("TRADERSPOST_CONNECTION_ACCOUNT_ID")

if account:
    order = CreateOrderInput(symbol="AAPL", side=OrderSide.BUY, order_type=OrderType.MARKET, quantity="1")

    try:
        print(client.orders.preview_create(UUID(account), order))
    except ApiError as error:
        print(error.status, error.code, error.message)
        raise
    except TradersPostError as error:  # no answer, a timeout, a bad argument
        print(error.message)
        raise
