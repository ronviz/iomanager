from __future__ import annotations

from abc import ABC, abstractmethod

from iomanager.message import Message
from iomanager.transaction import Transaction


class PoisonHandler(ABC):
    @abstractmethod
    async def handle(self, message: Message, transaction: Transaction) -> None:
        """Quarantine a poison message (e.g., publish to DLQ, save to S3, or log)."""
