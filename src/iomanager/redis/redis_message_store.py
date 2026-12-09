from io import BytesIO
from typing import override

from redis import RedisError
from redis.asyncio import Redis

from iomanager.exceptions.base_exception import IOManagerException
from iomanager.message import Message
from iomanager.store.message_store import MessageNotFoundError, MessageStore
from iomanager.transaction.noop_transaction import NoopTransaction


class RedisMessageStore(MessageStore):
    def __init__(self, redis_client: Redis):
        self._redis_client = redis_client

    @override
    async def get_message(self, key: str) -> Message:
        try:
            value = await self._redis_client.get(key)
            if value is None:
                raise MessageNotFoundError("Key doesnt exist in redis")
            return Message(
                data=BytesIO(value.encode()),
                metadata={},
                transaction=NoopTransaction,
            )
        except RedisError as e:
            raise IOManagerException() from e

    @override
    async def put_message(self, key: str, message: Message):
        try:
            message.data.seek(0)
            value = message.data.read().decode()
            await self._redis_client.set(key, value)
        except RedisError as e:
            raise IOManagerException() from e

    @override
    async def delete_message(self, key: str) -> Message:
        try:
            value = await self._redis_client.getdel(key)
            if value is None:
                raise MessageNotFoundError("Key doesnt exist in redis")
            return Message(
                data=BytesIO(value.encode()),
                metadata={},
                transaction=NoopTransaction,
            )
        except RedisError as e:
            raise IOManagerException() from e
