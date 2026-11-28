from typing import override

from iomanager.input.posion.poison_handler import PoisonHandler
from iomanager.iomanager import IOManager
from iomanager.message import Message
from iomanager.output.message_publisher import MessagePublisher
from iomanager.output.output_manager import OutputManager
from iomanager.transaction import Transaction


class OutputManagerPoisonHandler(PoisonHandler, IOManager):
    def __init__(self, output_manager: OutputManager, dlq_name: str) -> None:
        self._output_manager = output_manager
        self._dlq_name = dlq_name
        self._publisher: MessagePublisher | None = None

    @override
    async def connect(self) -> None:
        await self._output_manager.connect()

    @override
    async def close(self) -> None:
        await self._output_manager.close()

    @override
    async def handle(self, message: Message, transaction: Transaction) -> None:
        if self._publisher is None:
            self._publisher = await self._output_manager.get_message_publisher(
                self._dlq_name
            )
        await self._publisher.send_message(message)
