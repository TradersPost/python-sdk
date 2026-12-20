"""Lists your strategies, then previews an order (nothing is sent to the broker)."""

import os
from uuid import UUID

from traderspost import Client, TradersPostError
from traderspost.models import CreateOrderInput, OrderSide, OrderTypeValue

client = Client()  # TRADERSPOST_TOKEN, and TRADERSPOST_BASE_URL for another server

for strategy in client.strategies.list_all(owned=True):
    print(strategy.id, strategy.name)

account = os.environ.get("TRADERSPOST_CONNECTION_ACCOUNT_ID")

if account:
    order = CreateOrderInput(symbol="AAPL", side=OrderSide.BUY, order_type=OrderTypeValue.MARKET, quantity="1")

    try:
        print(client.orders.preview_create(UUID(account), order))
    except TradersPostError as error:
        print(error.status, error.code, error.message)
        raise
