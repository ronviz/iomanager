from io import BytesIO
from typing import override

from redis import RedisError
from redis.asyncio import Redis

from iomanager.exceptions.base_exception import IOManagerException
from iomanager.message import Message
from iomanager.store.message_store import MessageNotFoundError, MessageStore
from iomanager.transaction.noop_transaction import NoopTransaction


class RedisMessageStore(MessageStore):
    def __init__(self, key_prefix: str, redis_client: Redis):
        self._redis_client = redis_client
        self._key_prefix = key_prefix

    def _get_key(self, key: str) -> str:
        return f"{self._key_prefix}:{key}"

    @override
    async def get_message(self, key: str) -> Message:
        try:
            value = await self._redis_client.get(self._get_key(key))
            if value is None:
                raise MessageNotFoundError("Key doesnt exist in redis")
            if not isinstance(value, bytes):
                value = value.encode()
            return Message(
                data=BytesIO(value),
                metadata={},
                transaction=NoopTransaction(),
            )
        except RedisError as e:
            raise IOManagerException() from e

    @override
    async def put_message(self, key: str, message: Message):
        try:
            message.data.seek(0)
            value = message.data.read()
            await self._redis_client.set(self._get_key(key), value)
        except RedisError as e:
            raise IOManagerException() from e

    @override
    async def delete_message(self, key: str) -> Message:
        try:
            value = await self._redis_client.getdel(self._get_key(key))
            if value is None:
                raise MessageNotFoundError("Key doesnt exist in redis")
            if not isinstance(value, bytes):
                value = value.encode()
            return Message(
                data=BytesIO(value),
                metadata={},
                transaction=NoopTransaction(),
            )
        except RedisError as e:
            raise IOManagerException() from e
