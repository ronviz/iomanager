from __future__ import annotations

import logging

from redis.asyncio import Redis

from iomanager.iomanager import IOManager
from iomanager.lock.lock_factory import LockFactory
from iomanager.redis.redis_lock import RedisLock

logger = logging.getLogger(__name__)


class RedisLockFactory(LockFactory, IOManager):
    def __init__(
        self,
        host: str,
        port: int,
        db: int = 0,
        password: str | None = None,
        key_prefix: str = "lock",
        default_ttl_seconds: float = 30.0,
    ) -> None:
        self._host = host
        self._port = port
        self._db = db
        self._password = password
        self._key_prefix = key_prefix
        self._default_ttl_seconds = default_ttl_seconds
        self._client: Redis | None = None

    async def connect(self) -> None:
        if self._client is None:
            client = Redis(
                host=self._host,
                port=self._port,
                db=self._db,
                password=self._password,
                decode_responses=True,
            )
            await client.ping()  # type: ignore[misc]
            self._client = client

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _require_client(self) -> Redis:
        if self._client is None:
            raise RuntimeError(
                "RedisLockFactory is not connected. Call connect() first."
            )
        return self._client

    async def get_lock(self, name: str) -> RedisLock:
        client = self._require_client()
        key = f"{self._key_prefix}:{name}" if self._key_prefix else name
        redis_lock = client.lock(
            name=key,
            timeout=self._default_ttl_seconds,
            blocking=False,
        )
        return RedisLock(lock=redis_lock)
