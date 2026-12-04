from __future__ import annotations

from iomanager.input.posion.poison_handler import PoisonHandler
from iomanager.message import Message
from iomanager.rabbitmq.rabbitmq_input_transaction import RabbitMQInputTransaction


class RabbitMQPoisonHandler(PoisonHandler):
    async def handle(self, message: Message) -> None:
        if not isinstance(message.transaction, RabbitMQInputTransaction):
            raise TypeError(
                f"Expected RabbitMQInputTransaction, got {type(message.transaction).__name__}"
            )
        await message.transaction.reject()
