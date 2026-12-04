from __future__ import annotations

import logging
from io import BytesIO
from typing import TYPE_CHECKING

from iomanager.input.message_consumer import (
    MessageConsumer,
)
from iomanager.message import Message
from iomanager.rabbitmq.rabbitmq_input_transaction import RabbitMQInputTransaction

if TYPE_CHECKING:
    from aio_pika.abc import (
        AbstractIncomingMessage,
        AbstractQueueIterator,
        AbstractRobustQueue,
    )

logger = logging.getLogger(__name__)

RETRY_COUNT_HEADER = "x-retry-count"


class RabbitMQMessageConsumer(MessageConsumer):
    def __init__(self, queue: AbstractRobustQueue) -> None:
        self._queue = queue
        self._iterator: AbstractQueueIterator | None = None

    async def _get_iterator(self) -> AbstractQueueIterator:
        if self._iterator is None:
            iterator = self._queue.iterator()
            await iterator.__aenter__()
            self._iterator = iterator
        return self._iterator

    async def close(self) -> None:
        if self._iterator is not None:
            await self._iterator.__aexit__(None, None, None)
            self._iterator = None

    @staticmethod
    def _decode(incoming: AbstractIncomingMessage) -> tuple[BytesIO, dict[str, str]]:
        metadata: dict[str, str] = {
            str(key): str(val) if val is not None else ""
            for key, val in (incoming.headers or {}).items()
        }

        raw_retry = metadata.get(RETRY_COUNT_HEADER, "0")
        try:
            metadata[RETRY_COUNT_HEADER] = str(int(raw_retry))
        except ValueError:
            metadata[RETRY_COUNT_HEADER] = "0"

        return BytesIO(incoming.body), metadata

    async def get_message(self) -> Message:
        iterator = await self._get_iterator()
        incoming = await iterator.__anext__()
        data, metadata = self._decode(incoming)
        transaction = RabbitMQInputTransaction(incoming=incoming)
        return Message(data=data, metadata=metadata, transaction=transaction)
