from __future__ import annotations

import logging

from iomanager.input.posion.poison_handler import PoisonHandler
from iomanager.input.posion.retry_tracker import RetryTracker
from iomanager.message import Message
from iomanager.transaction import Transaction

logger = logging.getLogger(__name__)


class PoisonHandlingTransaction(Transaction):
    def __init__(
        self,
        transaction: Transaction,
        message: Message,
        retry_tracker: RetryTracker,
        poison_handler: PoisonHandler,
        attempts: int,
        max_retries: int = 3,
    ) -> None:
        self._transaction = transaction
        self._message = message
        self._retry_tracker = retry_tracker
        self._poison_handler = poison_handler
        self._attempts = attempts
        self._max_retries = max_retries
        self._completed = False

    @classmethod
    async def create(
        cls,
        transaction: Transaction,
        message: Message,
        retry_tracker: RetryTracker,
        poison_handler: PoisonHandler,
        max_retries: int = 3,
    ) -> PoisonHandlingTransaction:
        try:
            attempts = await retry_tracker.increment(message)
        except Exception:
            logger.exception(
                "RetryTracker.increment failed; defaulting attempt count to 1"
            )
            attempts = 1

        return cls(
            transaction=transaction,
            message=message,
            retry_tracker=retry_tracker,
            poison_handler=poison_handler,
            attempts=attempts,
            max_retries=max_retries,
        )

    @property
    def is_poisoned(self) -> bool:
        return self._attempts > self._max_retries

    async def quarantine(self) -> None:
        logger.error("Received poison message after %d attempts; quarantining")
        if self._completed:
            return
        self._completed = True

        try:
            await self._poison_handler.handle(self._message, self._transaction)
            await self._transaction.commit()
            await self._retry_tracker.clear(self._message)
        except Exception:
            logger.exception(
                "PoisonHandler failed after %d attempts; rolling back to prevent data loss",
                self._attempts,
            )
            await self._transaction.rollback()

    async def commit(self) -> None:
        if self._completed:
            return
        self._completed = True

        await self._transaction.commit()
        try:
            await self._retry_tracker.clear(self._message)
        except Exception:
            logger.exception("Failed to clear retry state after commit")

    async def rollback(self) -> None:
        if self._completed:
            return

        if self._attempts >= self._max_retries:
            await self.quarantine()
            return

        self._completed = True
        await self._transaction.rollback()
