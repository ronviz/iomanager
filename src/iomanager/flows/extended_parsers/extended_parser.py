from abc import ABC, abstractmethod

from iomanager.flows.product import Product
from iomanager.transaction.transaction import Transaction


class ExtendedParser[Base](ABC):
    @abstractmethod
    async def run_for_base(
        self, base: Base, product: Product, transaction: Transaction
    ) -> list[Product]:
        pass
