from __future__ import annotations

from typing import TYPE_CHECKING

from iomanager.input.posion.retry_tracker import RetryTracker
from iomanager.kafka.kafka_message_decoder import RETRY_COUNT_HEADER

if TYPE_CHECKING:
    from iomanager.message import Message


class KafkaRetryTracker(RetryTracker):
    async def increment(self, message: Message) -> int:
        raw_count = message.metadata.get(RETRY_COUNT_HEADER, "0")
        try:
            current = int(raw_count)
        except ValueError:
            current = 0

        attempts = current + 1
        message.metadata[RETRY_COUNT_HEADER] = str(attempts)
        return attempts

    async def clear(self, message: Message) -> None:
        message.metadata.pop(RETRY_COUNT_HEADER, None)
