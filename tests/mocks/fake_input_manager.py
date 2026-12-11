from collections.abc import Sequence
from typing import override

from iomanager.input.input_manager import InputManager, MessageConsumerNotFoundError
from iomanager.input.message_consumer import MessageConsumer
from iomanager.message import Message
from tests.mocks.fake_input_transaction import FakeInputTransaction
from tests.mocks.spy_mixin import SpyMixin


class FakeMessageConsumer(MessageConsumer, SpyMixin):
    def __init__(self, messages: Sequence[Message]):
        self.queue = list(messages)
        super().__init__()

    @override
    async def get_message(self) -> Message:
        message = self.queue.pop(0)
        return Message(
            data=message.data,
            metadata=message.metadata,
            transaction=FakeInputTransaction(
                original_message=message, input_queue=self.queue
            ),
        )


class FakeInputManager(InputManager, SpyMixin):
    def __init__(self, source_to_messages: dict[str, Sequence[Message]]):
        self.source_to_consumer: dict[str, MessageConsumer] = {}
        for source, messages in source_to_messages.items():
            self.source_to_consumer[source] = FakeMessageConsumer(messages)
        super().__init__()

    @override
    async def connect(self):
        pass

    @override
    async def close(self):
        pass

    @override
    async def get_message_consumer(self, source: str) -> MessageConsumer:
        if source not in self.source_to_consumer:
            raise MessageConsumerNotFoundError()
        return self.source_to_consumer[source]
