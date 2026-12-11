from typing import Sequence, override
from unittest.mock import Mock

from iomanager.input.input_manager import InputManager
from iomanager.input.message_consumer import MessageConsumer
from iomanager.message import Message
from tests.mocks.fake_input_transaction import FakeInputTransaction
from tests.mocks.spy_mixin import SpyMixin


class FakeMessageConsumer(MessageConsumer, SpyMixin):
    def __init__(self, messages: list[Message]):
        self.queue = messages
        super.__init__()

    @override
    async def get_message(self) -> Message:
        message = self.queue.pop(self.index)
        return Message(
            data=message.data,
            metadata=message.metadata,
            transaction=FakeInputTransaction(
                original_message=message,
                input_queue=self.queue
            )
        )


class FakeInputManager(InputManager, SpyMixin):
    def __init__(self, source_to_messages: dict[str, Sequence[Message]]):
        self.source_to_consumer: dict[str, MessageConsumer] = dict()
        for source, messages in source_to_messages.items():
            self.source_to_consumer[source] = FakeMessageConsumer(messages)
        super.__init__()

    @override
    async def connect(self):
        pass

    @override
    async def close(self):
        pass

    @override
    async def get_message_consumer(self, source: str) -> MessageConsumer:
        return self.source_to_consumer.get(source, Mock())
