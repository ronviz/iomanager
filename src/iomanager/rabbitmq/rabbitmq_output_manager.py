from __future__ import annotations

from typing import TYPE_CHECKING

import aio_pika
from aio_pika.exceptions import AMQPChannelError, ChannelNotFoundEntity

from iomanager.output.output_manager import MessagePublisherNotFoundError, OutputManager
from iomanager.rabbitmq.rabbitmq_message_publisher import RabbitMQMessagePublisher

if TYPE_CHECKING:
    from aio_pika.abc import (
        AbstractRobustChannel,
        AbstractRobustConnection,
    )


class RabbitMQOutputManager(OutputManager):
    def __init__(
        self,
        host: str,
        port: int = 5672,
        username: str = "guest",
        password: str = "guest",
        virtualhost: str = "/",
    ) -> None:
        self._host = host
        self._port = port
        self._username = username
        self._password = password
        self._virtualhost = virtualhost
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractRobustChannel | None = None

    async def connect(self) -> None:
        if self._connection is None or self._connection.is_closed:
            self._connection = await aio_pika.connect_robust(
                host=self._host,
                port=self._port,
                login=self._username,
                password=self._password,
                virtualhost=self._virtualhost,
            )
            self._channel = await self._connection.channel()

    async def close(self) -> None:
        if self._channel is not None and not self._channel.is_closed:
            await self._channel.close()
            self._channel = None

        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()
            self._connection = None

    def _require_connection(
        self,
    ) -> tuple[AbstractRobustConnection, AbstractRobustChannel]:
        if (
            self._connection is None
            or self._connection.is_closed
            or self._channel is None
            or self._channel.is_closed
        ):
            raise RuntimeError(
                "RabbitMQOutputManager is not connected. Call connect() first."
            )
        return self._connection, self._channel

    async def _queue_exists(
        self, connection: AbstractRobustConnection, name: str
    ) -> bool:
        probe_channel = await connection.channel()
        try:
            await probe_channel.declare_queue(name, passive=True)
            return True
        except (ChannelNotFoundEntity, AMQPChannelError):
            return False
        finally:
            if not probe_channel.is_closed:
                await probe_channel.close()

    async def _exchange_exists(
        self, connection: AbstractRobustConnection, name: str
    ) -> bool:
        probe_channel = await connection.channel()
        try:
            await probe_channel.declare_exchange(name, passive=True)
            return True
        except (ChannelNotFoundEntity, AMQPChannelError):
            return False
        finally:
            if not probe_channel.is_closed:
                await probe_channel.close()

    async def get_message_publisher(self, destination: str) -> RabbitMQMessagePublisher:
        connection, channel = self._require_connection()

        if await self._queue_exists(connection, destination):
            return RabbitMQMessagePublisher(
                exchange=channel.default_exchange,
                routing_key=destination,
            )

        if await self._exchange_exists(connection, destination):
            exchange = await channel.declare_exchange(destination, passive=True)
            return RabbitMQMessagePublisher(
                exchange=exchange,
                routing_key="",
            )

        raise MessagePublisherNotFoundError(
            f"RabbitMQ queue or exchange '{destination}' does not exist."
        )
