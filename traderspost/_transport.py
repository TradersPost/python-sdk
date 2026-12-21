"""The type the resource classes take to send their requests. Clients build it; it is not part of the public API."""

from traderspost._generated.api_client import ApiClient


class Transport(ApiClient):
    """The SDK's request sender (private): ``Client`` and ``AsyncClient`` hand it to the resource classes."""
