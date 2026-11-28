from __future__ import annotations

from iomanager.input.posion.poison_handler import PoisonHandler
from iomanager.message import Message
from iomanager.rabbitmq.rabbitmq_input_transaction import RabbitMQInputTransaction
from iomanager.transaction import Transaction


class RabbitMQPoisonHandler(PoisonHandler):
    async def handle(self, message: Message, transaction: Transaction) -> None:
        if not isinstance(transaction, RabbitMQInputTransaction):
            raise TypeError(
                f"Expected RabbitMQInputTransaction, got {type(transaction).__name__}"
            )
        await transaction.reject()
