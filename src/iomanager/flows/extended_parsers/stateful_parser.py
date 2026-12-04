import asyncio
import json
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from typing import Any, override

from iomanager.flows.extended_parsers.extended_parser import ExtendedParser
from iomanager.flows.parsers.parser import Parser
from iomanager.flows.product import Product
from iomanager.lock.context_manager_lock import ContextManagerLock
from iomanager.lock.lock_factory import LockFactory
from iomanager.message import Message
from iomanager.store.message_store import MessageStore
from iomanager.transaction.noop_transaction import NoopTransaction
from iomanager.transaction.transaction import Transaction


class StateManager(ABC):
    @abstractmethod
    def get_state(self, state_id: str) -> dict[Any, Any]:
        pass

    @abstractmethod
    def set_state(self, state_id: str, new_state: dict[Any, Any]) -> None:
        pass


class StatefulParserBase(Parser):
    @property
    def state_manager(self) -> StateManager:
        if not hasattr(self, "_state_manager"):
            raise RuntimeError("StatefulParser called not using exetended parsing")
        return self._state_manager

    @state_manager.setter
    def state_manager(self, state_manager: StateManager):
        self._state_manager = state_manager


class MessageStoreStateManager(StateManager):
    def __init__(self, message_store: MessageStore, lock_factory: LockFactory):
        self._message_store = message_store
        self._lock_factory = lock_factory
        self._executor = ThreadPoolExecutor(max_workers=1)

    async def _get_state(self, state_id: str) -> dict[Any, Any]:
        async with ContextManagerLock(await self._lock_factory.get_lock(state_id)):
            message = await self._message_store.get_message(state_id)
            message.data.seek(0)
            return json.loads(message.data.read())

    async def _set_state(self, state_id: str, new_state: dict[Any, Any]) -> None:
        async with ContextManagerLock(await self._lock_factory.get_lock(state_id)):
            message = Message(
                data=BytesIO(json.dumps(new_state).encode("utf-8")),
                metadata={},
                transaction=NoopTransaction(),
            )
            await self._message_store.put_message(state_id, message)

    @override
    def get_state(self, state_id: str) -> dict[Any, Any]:
        future = self._executor.submit(asyncio.run, self._get_state(state_id))
        return future.result()

    @override
    def set_state(self, state_id: str, new_state: dict[Any, Any]) -> None:
        future = self._executor.submit(
            asyncio.run, self._set_state(state_id, new_state)
        )
        return future.result()


class StatefulParserRanner(ExtendedParser[StatefulParserBase]):
    def __init__(self, message_store: MessageStore, lock_factory: LockFactory):
        self._state_manager = MessageStoreStateManager(message_store, lock_factory)

    @override
    async def run_for_base(
        self, base: StatefulParserBase, product: Product, transaction: Transaction
    ) -> list[Product]:
        base.state_manager = self._state_manager
        return base.parse(product)
