from typing import override

from iomanager.lock.lock import Lock, LockedError
from iomanager.lock.lock_factory import LockFactory
from tests.mocks.spy_mixin import SpyMixin


class FakeLock(Lock, SpyMixin):
    def __init__(self):
        self._is_locked = False
        super().__init__()

    @override
    async def lock(self) -> None:
        if self._is_locked:
            raise LockedError
        self._is_locked = True

    @override
    async def release(self) -> None:
        self._is_locked = False


class FakeLockFactory(LockFactory, SpyMixin):
    def __init__(self):
        self.name_to_lock: dict[str, FakeLock] = dict()
        super().__init__()

    @override
    async def get_lock(self, name: str) -> Lock:
        lock = FakeLock()
        self.name_to_lock[name] = lock
        return lock
    