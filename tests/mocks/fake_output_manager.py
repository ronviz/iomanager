from typing import override

from iomanager.message import Message
from iomanager.output.message_publisher import MessagePublisher
from iomanager.output.output_manager import OutputManager
from tests.mocks.spy_mixin import SpyMixin


class FakeMessagePublisher(MessagePublisher, SpyMixin):
    def __init__(self):
        self.queue: list[Message] = []
        super().__init__()

    @override
    async def send_message(self, message: Message) -> None:
        self.queue.append(message)

class FakeOutputManager(OutputManager, SpyMixin):
    def __init__(self):
        self.destination_to_publisher: dict[str, MessagePublisher] = dict()
        super().__init__()

    @override
    async def connect(self):
        pass

    @override
    async def close(self):
        pass

    @override
    async def get_message_publisher(self, destination: str) -> MessagePublisher:
        publisher = FakeMessagePublisher()
        self.destination_to_publisher[destination] = publisher
        return publisher
