from abc import ABC, abstractmethod

from iomanager.flows.product import Product


class Parser(ABC):
    @abstractmethod
    def parse(self, product: Product) -> list[Product]:
        pass
