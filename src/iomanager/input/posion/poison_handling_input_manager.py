from iomanager.input.input_manager import InputManager
from iomanager.input.posion.poison_handler import PoisonHandler
from iomanager.input.posion.poisong_handling_message_consumer import (
    PoisonHandlingMessageConsumer,
)
from iomanager.input.posion.retry_tracker import RetryTracker
from iomanager.iomanager import IOManager


class PoisonHandlingInputManager(InputManager):
    def __init__(
        self,
        input_manager: InputManager,
        retry_tracker: RetryTracker,
        poison_handler: PoisonHandler,
        max_retries: int,
    ) -> None:
        self._input_manager = input_manager
        self._retry_tracker = retry_tracker
        self._poison_handler = poison_handler
        self._max_retries = max_retries

    async def connect(self) -> None:
        await self._input_manager.connect()
        if isinstance(self._retry_tracker, IOManager):
            await self._retry_tracker.connect()
        if isinstance(self._poison_handler, IOManager):
            await self._poison_handler.connect()

    async def close(self) -> None:
        await self._input_manager.close()
        if isinstance(self._retry_tracker, IOManager):
            await self._retry_tracker.close()
        if isinstance(self._poison_handler, IOManager):
            await self._poison_handler.close()

    async def get_message_consumer(self, source: str) -> PoisonHandlingMessageConsumer:
        inner_consumer = await self._input_manager.get_message_consumer(source)
        return PoisonHandlingMessageConsumer(
            consumer=inner_consumer,
            retry_tracker=self._retry_tracker,
            poison_handler=self._poison_handler,
            max_retries=self._max_retries,
        )
