from __future__ import annotations

from abc import ABC, abstractmethod

from iomanager.message import Message


class RetryTracker(ABC):
    @abstractmethod
    async def increment(self, message: Message) -> int:
        """Record a failed attempt for the message and return the total failure count."""

    @abstractmethod
    async def clear(self, message: Message) -> None:
        """Remove tracking state once the message is committed or quarantined."""
