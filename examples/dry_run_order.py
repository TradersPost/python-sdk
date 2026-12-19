"""Lists your strategies, then previews an order (dry_run=true: nothing is sent to the broker)."""

import os
from uuid import UUID

from traderspost import Client, ProblemError
from traderspost.models import CreateOrderInput, CreateOrderInputQuantity, OrderSide, OrderTypeValue

client = Client(
    token=os.environ["TRADERSPOST_TOKEN"],
    base_url=os.environ.get("TRADERSPOST_API_URL", "https://api.traderspost.io"),
)

for strategy in Client.paginate(client.strategies.list, owned=True):
    print(strategy.id, strategy.name)

account = os.environ.get("TRADERSPOST_CONNECTION_ACCOUNT_ID")

if account:
    try:
        answer = client.orders.create(
            UUID(account),
            CreateOrderInput(symbol="AAPL", side=OrderSide.BUY, order_type=OrderTypeValue.MARKET, quantity=CreateOrderInputQuantity("1")),
            dry_run=True,
        )
        print(answer)
    except ProblemError as error:
        print(error.status, error.code, error.message)
        raise
