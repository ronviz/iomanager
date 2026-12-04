from typing import override

from iomanager.transaction.transaction import Transaction


class NoopTransaction(Transaction):
    @override
    async def commit(self) -> None:
        pass

    @override
    async def rollback(self) -> None:
        pass
