from iomanager.input.message_consumer import MessageConsumer
from iomanager.input.posion.poison_handler import PoisonHandler
from iomanager.input.posion.poison_handling_transaction import PoisonHandlingTransaction
from iomanager.input.posion.retry_tracker import RetryTracker
from iomanager.message import Message


class PoisonHandlingMessageConsumer(MessageConsumer):
    def __init__(
        self,
        consumer: MessageConsumer,
        retry_tracker: RetryTracker,
        poison_handler: PoisonHandler,
        max_retries: int,
    ) -> None:
        self._consumer = consumer
        self._retry_tracker = retry_tracker
        self._poison_handler = poison_handler
        self._max_retries = max_retries

    async def get_message(self) -> Message:
        while True:
            message = await self._consumer.get_message()
            poison_transaction = await PoisonHandlingTransaction.create(
                message=message,
                retry_tracker=self._retry_tracker,
                poison_handler=self._poison_handler,
                max_retries=self._max_retries,
            )
            message.transaction = poison_transaction

            if poison_transaction.is_poisoned:
                await poison_transaction.quarantine()
                continue
            return message
