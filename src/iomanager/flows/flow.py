from abc import ABC, abstractmethod

from iomanager.flows.parsers.parser import Parser
from iomanager.flows.product import Product


class Flow(ABC):
    @abstractmethod
    def get_parsers(self, product: Product) -> list[Parser]:
        pass

    @abstractmethod
    def get_destinations(self, product: Product) -> list[str]:
        pass
