from __future__ import annotations

import logging

from redis.asyncio.lock import Lock as AsyncRedisLock
from redis.exceptions import LockError

from iomanager.lock.lock import Lock, LockedError

logger = logging.getLogger(__name__)


class RedisLock(Lock):
    def __init__(self, lock: AsyncRedisLock) -> None:
        self._lock = lock

    async def lock(self) -> None:
        acquired = await self._lock.acquire(blocking=False)
        if not acquired:
            raise LockedError(f"Lock '{self._lock.name}' is already acquired.")

    async def release(self) -> None:
        try:
            await self._lock.release()
        except LockError:
            # Raised if the lock already expired or was never acquired by this instance
            logger.warning(
                "Redis lock '%s' was not owned or already expired.", self._lock.name
            )
        except Exception:
            logger.exception("Failed to release Redis lock '%s'", self._lock.name)
