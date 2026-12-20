from traderspost import Client

client = Client()  # reads the token from TRADERSPOST_TOKEN

for strategy in client.strategies.list_all(owned=True):
    print(strategy.id, strategy.name)
