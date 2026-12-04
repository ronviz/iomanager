from collections.abc import Awaitable, Callable
from typing import Any, override

from iomanager.transaction import Transaction


class CallbackTransaction(Transaction):
    def __init__(
        self,
        commit_callback: Callable[[], Awaitable[Any]] | None = None,
        rollback_callback: Callable[[], Awaitable[Any]] | None = None,
    ) -> None:
        self._commit_callback = commit_callback
        self._rollback_callback = rollback_callback

    @override
    async def commit(self) -> None:
        if self._commit_callback:
            await self._commit_callback()

    @override
    async def rollback(self) -> None:
        if self._rollback_callback:
            await self._rollback_callback()
