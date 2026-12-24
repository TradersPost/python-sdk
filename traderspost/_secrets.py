"""The base of every generated model. A webhook's address and a streaming ticket are secrets (whoever holds one can use it), so
``repr``, ``str`` and ``to_str`` mask them, inside another model too. The fields, ``to_dict`` and ``to_json`` keep them."""

from typing import Any, Iterator, Tuple

from pydantic import BaseModel

_SECRETS = {"StreamingEndpoint": ("ticket",), "WebhookUrl": ("url",)}


class Model(BaseModel):
    def __repr_args__(self) -> Iterator[Tuple[Any, Any]]:
        secrets = _SECRETS.get(type(self).__name__, ())

        for name, value in super().__repr_args__():
            yield name, "**********" if name in secrets else value
