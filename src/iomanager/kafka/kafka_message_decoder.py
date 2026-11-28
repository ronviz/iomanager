from __future__ import annotations

import logging
from io import BytesIO
from typing import Any

from aiokafka.structs import ConsumerRecord

from iomanager.message import Message

logger = logging.getLogger(__name__)


RETRY_COUNT_HEADER = "x-retry-count"


class KafkaMessageDecoder:
    def decode(self, record: ConsumerRecord[Any, Any]) -> Message:
        raw_bytes = record.value if isinstance(record.value, bytes) else b""
        metadata = {
            key: val.decode("utf-8") if val is not None else ""
            for key, val in (record.headers or ())
        }

        raw_retry = metadata.get(RETRY_COUNT_HEADER, "0")
        try:
            metadata[RETRY_COUNT_HEADER] = str(int(raw_retry))
        except ValueError:
            metadata[RETRY_COUNT_HEADER] = "0"
            logger.warning(
                "Could not read retry count. Make sure to use Kafka 4.x or higher to be able to Use KafkaRetryTracker"
            )
        return Message(data=BytesIO(raw_bytes), metadata=metadata)
