import asyncio
from abc import abstractmethod
from collections.abc import Generator
from itertools import batched
from typing import override

from iomanager.flows.extended_parsers.extended_parser import ExtendedParser
from iomanager.flows.parsers.parser import Parser
from iomanager.flows.product import Product
from iomanager.output.message_publisher import MessagePublisher
from iomanager.schematics.schematic_serializer import SchematicSerializer
from iomanager.transaction.transaction import Transaction


class GeneratorParserBase(Parser):
    @abstractmethod
    def generate_children(self, product: Product) -> Generator[Product, None, None]:
        pass

    @override
    def parse(self, product: Product) -> list[Product]:
        raise RuntimeError("This should not be called")


class GeneratorParserRunner(ExtendedParser[GeneratorParserBase]):
    """
    Gets children using base and immedietly publishes to message_publisher.
    Allowing concurent flows to immedietly work on the child products
    """

    def __init__(self, message_publisher: MessagePublisher):
        self._message_publisher = message_publisher

    @override
    async def run_for_base(
        self, base: GeneratorParserBase, product: Product, transaction: Transaction
    ) -> list[Product]:
        for batch in batched(base.generate_children(product), 10):
            async with asyncio.TaskGroup() as tg:
                for item in batch:
                    message = SchematicSerializer.schema_to_message(item)
                    tg.create_task(self._message_publisher.send_message(message))
        return []
