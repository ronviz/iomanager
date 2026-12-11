from typing import override

from iomanager.message import Message
from iomanager.transaction.transaction import Transaction
from tests.mocks.spy_mixin import SpyMixin


class FakeInputTransaction(Transaction, SpyMixin):
    def __init__(self, original_message: Message, input_queue: list[Message]):
        self.original_message = original_message
        self.input_queue = input_queue
        super().__init__()

    @override
    async def commit(self) -> None:
        pass

    @override
    async def rollback(self) -> None:
        self.input_queue.insert(0, self.original_message)
