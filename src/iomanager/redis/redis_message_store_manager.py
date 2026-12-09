from typing import override

from iomanager.store.message_store import MessageStore
from iomanager.store.message_store_manager import MessageStoreManager


class RedisMessageStoreManager(MessageStoreManager):
    def __init__(self):
        pass
    @override
    async def connect(self) -> None:
        pass

    @override
    async def close(self) -> None:
        pass

    @override
    async def get_message_store(self, name: str) -> MessageStore:
        pass
