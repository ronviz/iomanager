from __future__ import annotations

from typing import override
from uuid import uuid4

from iomanager.input.posion.poison_handler import PoisonHandler
from iomanager.iomanager import IOManager
from iomanager.message import Message
from iomanager.store.message_store import MessageStore
from iomanager.store.message_store_manager import MessageStoreManager
from iomanager.transaction import Transaction


class MessageStorePoisonHandler(PoisonHandler, IOManager):
    def __init__(
        self,
        store_manager: MessageStoreManager,
        dlq_name: str,
    ) -> None:
        self._store_manager = store_manager
        self._dlq_name = dlq_name
        self._store: MessageStore | None = None

    @override
    async def connect(self) -> None:
        await self._store_manager.connect()
        self._store = await self._store_manager.get_message_store(self._dlq_name)

    @override
    async def close(self) -> None:
        await self._store_manager.close()

    @override
    async def handle(self, message: Message, transaction: Transaction) -> None:
        if self._store is None:
            raise RuntimeError("Message store is not connected")
        await self._store.put_message(uuid4().hex, message)
