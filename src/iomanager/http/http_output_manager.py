from __future__ import annotations

import httpx

from iomanager.http.http_message_publisher import HttpMessagePublisher
from iomanager.output.output_manager import OutputManager


class HttpOutputManager(OutputManager):
    def __init__(
        self,
        host: str,
        port: int,
        scheme: str = "http",
        timeout: float = 10.0,
    ) -> None:
        self._base_url = f"{scheme}://{host}:{port}"
        self._timeout = timeout
        self._client: httpx.AsyncClient | None = None

    async def connect(self) -> None:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                timeout=self._timeout,
            )

    async def close(self) -> None:
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()
            self._client = None

    def _require_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            raise RuntimeError(
                "HttpOutputManager is not connected. Call connect() first."
            )
        return self._client

    async def get_message_publisher(self, destination: str) -> HttpMessagePublisher:
        client = self._require_client()
        return HttpMessagePublisher(client=client, uri=destination)
