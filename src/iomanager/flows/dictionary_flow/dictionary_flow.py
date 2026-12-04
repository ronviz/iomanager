from collections import defaultdict
from typing import override

from iomanager.flows.flow import Flow
from iomanager.flows.parsers.parser import Parser
from iomanager.flows.product import Product


class DictionaryFlow(Flow):
    def __init__(self):
        self._product_type_to_parsers: dict[str, list[Parser]] = defaultdict(list)
        self._product_type_to_destinations: dict[str, list[str]] = defaultdict(list)

    def register_parser(self, product_type: str, parser: Parser):
        self._product_type_to_parsers[product_type].append(parser)

    def register_destination(self, product_type: str, destination: str):
        self._product_type_to_destinations[product_type].append(destination)

    @override
    def get_parsers(self, product: Product) -> list[Parser]:
        return self._product_type_to_parsers[product.product_type]

    @override
    def get_destinations(self, product: Product) -> list[str]:
        return self._product_type_to_destinations[product.product_type]
