from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import aio_pika
from aio_pika.exceptions import AMQPChannelError, ChannelNotFoundEntity

from iomanager.input.input_manager import InputManager, MessageConsumerNotFoundError
from iomanager.rabbitmq.rabbitmq_message_consumer import RabbitMQMessageConsumer

if TYPE_CHECKING:
    from aio_pika.abc import (
        AbstractRobustChannel,
        AbstractRobustConnection,
    )

logger = logging.getLogger(__name__)


class RabbitMQInputManager(InputManager):
    def __init__(
        self,
        host: str,
        port: int = 5672,
        username: str = "guest",
        password: str = "guest",
        virtualhost: str = "/",
        prefetch_count: int = 1,
    ) -> None:
        self._host = host
        self._port = port
        self._username = username
        self._password = password
        self._virtualhost = virtualhost
        self._prefetch_count = prefetch_count
        self._connection: AbstractRobustConnection | None = None
        self._channels: list[AbstractRobustChannel] = []
        self._consumers: list[RabbitMQMessageConsumer] = []

    async def connect(self) -> None:
        if self._connection is None or self._connection.is_closed:
            self._connection = await aio_pika.connect_robust(
                host=self._host,
                port=self._port,
                login=self._username,
                password=self._password,
                virtualhost=self._virtualhost,
            )

    async def close(self) -> None:
        for consumer in self._consumers:
            await consumer.close()
        self._consumers.clear()

        for channel in self._channels:
            if not channel.is_closed:
                await channel.close()
        self._channels.clear()

        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()
            self._connection = None

    def _require_connection(self) -> AbstractRobustConnection:
        if self._connection is None or self._connection.is_closed:
            raise RuntimeError(
                "RabbitMQInputManager is not connected. Call connect() first."
            )
        return self._connection

    async def get_message_consumer(self, source: str) -> RabbitMQMessageConsumer:
        connection = self._require_connection()
        channel = await connection.channel()

        try:
            await channel.set_qos(prefetch_count=self._prefetch_count)
            queue = await channel.declare_queue(source, passive=True)
        except (ChannelNotFoundEntity, AMQPChannelError) as exc:
            if not channel.is_closed:
                await channel.close()
            raise MessageConsumerNotFoundError(
                f"RabbitMQ queue '{source}' does not exist."
            ) from exc
        except Exception:
            if not channel.is_closed:
                await channel.close()
            raise

        self._channels.append(channel)
        consumer = RabbitMQMessageConsumer(queue=queue)
        self._consumers.append(consumer)
        return consumer
