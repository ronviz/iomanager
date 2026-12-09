from typing import override

from redis.asyncio import ConnectionPool, Redis

from iomanager.redis.redis_message_store import RedisMessageStore
from iomanager.store.message_store import MessageStore
from iomanager.store.message_store_manager import MessageStoreManager


class RedisMessageStoreManager(MessageStoreManager):
    def __init__(
        self,
        host: str,
        port: int,
        username: str,
        password: str,
        db: int,
        max_connections=20,
    ):
        self._connection_pool = ConnectionPool(
            host=host,
            port=port,
            db=db,
            username=username,
            password=password,
            max_connections=max_connections,
            decode_responses=False,
        )

    @override
    async def connect(self) -> None:
        async with Redis(connection_pool=self._connection_pool) as client:
            await client.ping()

    @override
    async def close(self) -> None:
        await self._connection_pool.aclose()

    @override
    async def get_message_store(self, name: str) -> MessageStore:
        return RedisMessageStore(
            key_prefix=name, redis_client=Redis(connection_pool=self._connection_pool)
        )
