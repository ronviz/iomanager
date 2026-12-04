from iomanager.lock.blocking_lock import BlockingLock
from iomanager.lock.lock import Lock


class ContextManagerLock:
    def __init__(self, lock: Lock):
        if not isinstance(lock, BlockingLock):
            self._lock = BlockingLock(lock)
        self._lock = lock

    async def __aenter__(self):
        await self._lock.lock()

    async def __aexit__(self, exc_type, exc_value, traceback):
        await self._lock.release()
