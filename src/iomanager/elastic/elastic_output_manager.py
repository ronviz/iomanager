from collections.abc import Sequence

from cachetools import TTLCache
from elasticsearch import AsyncElasticsearch, NotFoundError

from iomanager.elastic.elastic_message_publisher import ElasticsearchMessagePublisher
from iomanager.output.output_manager import MessagePublisherNotFoundError, OutputManager


class ElasticsearchOutputManager(OutputManager):
    def __init__(
        self,
        hosts: str | Sequence[str],
        is_data_stream: bool = False,
        api_key: str | tuple[str, str] | None = None,
        basic_auth: tuple[str, str] | None = None,
        verify_certs: bool = True,
        destination_cache_ttl: float = 60.0,
        destination_cache_maxsize: int = 1024,
    ) -> None:
        self._hosts = hosts
        self._is_data_stream = is_data_stream
        self._api_key = api_key
        self._basic_auth = basic_auth
        self._verify_certs = verify_certs
        self._client: AsyncElasticsearch | None = None
        self._verified_destinations: TTLCache[str, bool] = TTLCache(
            maxsize=destination_cache_maxsize,
            ttl=destination_cache_ttl,
        )

    async def connect(self) -> None:
        if self._client is None:
            self._client = AsyncElasticsearch(
                hosts=self._hosts,
                api_key=self._api_key,
                basic_auth=self._basic_auth,
                verify_certs=self._verify_certs,
            )

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()
            self._client = None
        self._verified_destinations.clear()

    def _require_client(self) -> AsyncElasticsearch:
        if self._client is None:
            raise RuntimeError(
                "ElasticsearchOutputManager is not connected. Call connect() first."
            )
        return self._client

    async def _ensure_destination_exists(
        self, client: AsyncElasticsearch, destination: str
    ) -> None:
        if destination in self._verified_destinations:
            return

        if self._is_data_stream:
            try:
                await client.indices.get_data_stream(name=destination)
            except NotFoundError as exc:
                raise MessagePublisherNotFoundError(
                    f"Elasticsearch data stream '{destination}' does not exist."
                ) from exc
        elif not await client.indices.exists(index=destination):
            raise MessagePublisherNotFoundError(
                f"Elasticsearch index '{destination}' does not exist."
            )

        self._verified_destinations[destination] = True

    async def get_message_publisher(
        self, destination: str
    ) -> ElasticsearchMessagePublisher:
        client = self._require_client()
        await self._ensure_destination_exists(client, destination)

        return ElasticsearchMessagePublisher(
            client=client,
            destination=destination,
            is_data_stream=self._is_data_stream,
        )
