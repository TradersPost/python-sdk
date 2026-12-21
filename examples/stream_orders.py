from traderspost import Client, StreamFatalError
from traderspost.stream_messages import OrderUpdate, PositionUpdate, Snapshot
from traderspost.streaming import Subscription

client = Client()

try:
    with client.stream("trading", Subscription.trading()) as stream:
        for message in stream:
            if isinstance(message, Snapshot):
                print("snapshot of", message.stream, "with", len(message.data), "items")
            elif isinstance(message, OrderUpdate):
                print(message.event, message.data.symbol, message.data.status, message.data.filled_quantity)
            elif isinstance(message, PositionUpdate):
                print("position", message.data.symbol, message.data.quantity)
except StreamFatalError as error:
    print("the stream was refused:", error.close_code)
