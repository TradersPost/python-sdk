"""Points the client at a development or staging stack with a private certificate authority. Nothing here runs against the API."""

from traderspost import AsyncClient, Client

# 1. Options: the address is only ever what you pass.
client = Client("tp_pat_dev", base_url="https://api.dev.example.test", gateway_url="wss://stream.dev.example.test", ca_bundle="/path/to/dev-ca.pem")

# 2. For development, tests and the CI of your own app: the variables TRADERSPOST_TOKEN, TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL,
#    read only when you call from_env (an argument still wins; an empty variable is not set).
from_the_environment = Client.from_env(ca_bundle="/path/to/dev-ca.pem")


async def asynchronous() -> None:
    async with AsyncClient.from_env() as other:
        await other.account.get()
