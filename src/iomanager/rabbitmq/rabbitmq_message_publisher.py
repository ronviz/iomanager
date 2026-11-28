from __future__ import annotations

from typing import TYPE_CHECKING

import aio_pika
from aio_pika import DeliveryMode

from iomanager.output.message_publisher import (
    MessagePublisher,
)

if TYPE_CHECKING:
    from aio_pika.abc import (
        AbstractExchange,
    )

    from iomanager.message import Message


class RabbitMQMessagePublisher(MessagePublisher):
    def __init__(
        self,
        exchange: AbstractExchange,
        routing_key: str,
    ) -> None:
        self._exchange = exchange
        self._routing_key = routing_key

    async def send_message(self, message: Message) -> None:
        message.data.seek(0)
        amqp_message = aio_pika.Message(
            body=message.data.read(),
            headers=dict(message.metadata),
            delivery_mode=DeliveryMode.PERSISTENT,
        )
        await self._exchange.publish(
            amqp_message,
            routing_key=self._routing_key,
        )
