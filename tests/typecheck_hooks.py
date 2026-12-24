"""What a type checker accepts for ``on_response``. ``mypy`` reads this file (see ``pyproject.toml``); no test runs it.

A ``type: ignore`` that nothing needs is itself an error in strict mode, so the last lines say that ``Client`` refuses an async hook.
"""

from __future__ import annotations

from uuid import UUID

from traderspost import AsyncClient, Client, ResponseInfo


def plain(info: ResponseInfo) -> None:
    pass


async def awaited(info: ResponseInfo) -> None:
    pass


async def asynchronous(client: AsyncClient, strategy_id: UUID) -> None:
    await client.strategies.list(on_response=plain)
    await client.strategies.list(on_response=awaited)
    await client.strategies.enable(strategy_id, on_response=awaited)
    await client.strategies.preview_enable(strategy_id, on_response=awaited)
    await client.streaming.open(on_response=awaited)

    async for _ in client.strategies.list_all(on_response=awaited):
        pass


def synchronous(client: Client) -> None:
    client.strategies.list(on_response=plain)
    client.strategies.list(on_response=awaited)  # type: ignore[arg-type]
