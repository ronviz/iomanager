from __future__ import annotations

import httpx

from iomanager.message import Message
from iomanager.output.message_publisher import MessagePublisher


class HttpMessagePublisher(MessagePublisher):
    def __init__(
        self,
        client: httpx.AsyncClient,
        uri: str,
        method: str = "POST",
    ) -> None:
        self._client = client
        self._uri = uri
        self._method = method

    async def send_message(self, message: Message) -> None:
        message.data.seek(0)
        response = await self._client.request(
            method=self._method,
            url=self._uri,
            content=message.data.read(),
            headers=dict(message.metadata),
        )
        response.raise_for_status()
