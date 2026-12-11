from typing import override

from iomanager.message import Message
from iomanager.store.message_store import MessageNotFoundError, MessageStore
from iomanager.store.message_store_manager import MessageStoreManager
from tests.mocks.spy_mixin import SpyMixin


class FakeMessageStore(MessageStore, SpyMixin):
    def __init__(self):
        self.store: dict[str, Message] = {}
        super().__init__()

    @override
    async def get_message(self, key: str) -> Message:
        message = self.store.get(key)
        if message is None:
            raise MessageNotFoundError()
        return message

    @override
    async def put_message(self, key: str, message: Message):
        self.store[key] = message

    @override
    async def delete_message(self, key: str) -> Message:
        if key not in self.store:
            raise MessageNotFoundError()
        return self.store.pop(key)


class FakeMessageStoreManager(MessageStoreManager, SpyMixin):
    def __init__(self):
        self.name_to_store: dict[str, FakeMessageStore] = {}
        super().__init__()

    @override
    async def connect(self):
        pass

    @override
    async def close(self):
        pass

    @override
    async def get_message_store(self, name: str) -> MessageStore:
        store = FakeMessageStore()
        self.name_to_store[name] = store
        return store
