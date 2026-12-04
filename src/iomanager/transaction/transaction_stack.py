import asyncio
import logging
from typing import override

from iomanager.transaction import Transaction

logger = logging.getLogger(__name__)


class TransactionStack(Transaction):
    def __init__(self) -> None:
        self._stack: list[Transaction] = []

    def push(self, transaction: Transaction) -> None:
        self._stack.append(transaction)

    @override
    async def commit(self) -> None:
        commit_tasks = (transaction.commit() for transaction in self._stack)
        results = await asyncio.gather(*commit_tasks, return_exceptions=True)
        for res in results:
            if isinstance(res, Exception):
                logger.exception("Error occurred while committing transaction")

    @override
    async def rollback(self) -> None:
        rollback_tasks = (transaction.rollback() for transaction in self._stack)
        results = await asyncio.gather(*rollback_tasks, return_exceptions=True)
        for res in results:
            if isinstance(res, Exception):
                logger.exception("Error occurred while rolling back transaction")
