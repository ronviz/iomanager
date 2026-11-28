import logging

from aio_pika.abc import AbstractIncomingMessage

from iomanager.transaction import Transaction

logger = logging.getLogger(__name__)


class RabbitMQInputTransaction(Transaction):
    def __init__(self, incoming: AbstractIncomingMessage) -> None:
        self._incoming = incoming
        self._completed = False

    async def commit(self) -> None:
        if self._completed:
            return
        self._completed = True

        try:
            await self._incoming.ack()
        except Exception:
            logger.exception("Failed to ack RabbitMQ message")

    async def rollback(self) -> None:
        if self._completed:
            return
        self._completed = True

        try:
            await self._incoming.nack(requeue=True)
        except Exception:
            logger.exception("Failed to nack/requeue RabbitMQ message")

    async def reject(self) -> None:
        if self._completed:
            return
        await self._incoming.nack(requeue=False)
        self._completed = True
