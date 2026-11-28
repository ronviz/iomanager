from __future__ import annotations

import json
from typing import Any

from elasticsearch import AsyncElasticsearch

from iomanager.exceptions.base_exception import IOManagerException
from iomanager.message import Message
from iomanager.output.message_publisher import MessagePublisher


class ElasticsearchSerializationError(IOManagerException):
    pass


class ElasticsearchMessagePublisher(MessagePublisher):
    def __init__(
        self,
        client: AsyncElasticsearch,
        destination: str,
        is_data_stream: bool = False,
    ) -> None:
        self._client = client
        self._destination = destination
        self._op_type: str = "create" if is_data_stream else "index"

    async def send_message(self, message: Message) -> None:
        message.data.seek(0)
        try:
            document: dict[str, Any] = json.loads(message.data.read())
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise ElasticsearchSerializationError(
                "Message payload must be valid UTF-8 encoded JSON."
            ) from exc

        if not isinstance(document, dict):
            raise ElasticsearchSerializationError(
                f"Elasticsearch document must be a JSON object, got {type(document).__name__}."
            )

        await self._client.index(
            index=self._destination,
            document=document,
            op_type=self._op_type,
        )
