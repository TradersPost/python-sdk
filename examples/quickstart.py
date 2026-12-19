import os

from traderspost import Client

client = Client(token=os.environ["TRADERSPOST_TOKEN"])

for strategy in Client.paginate(client.strategies.list, owned=True):
    print(strategy.id, strategy.name)
