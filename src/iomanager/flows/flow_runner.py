import logging
from typing import override

from iomanager.flows.extended_parsers.extended_parser import ExtendedParser
from iomanager.flows.flow import Flow
from iomanager.flows.product import Product
from iomanager.schematics.schematic_processor import SchematicProcessor, SchematicResult
from iomanager.transaction.transaction import Transaction

logger = logging.getLogger(__name__)


BAD_PRODUCT_DESTINATION = "BAD"


class BadProduct(Product):
    exc_info_type: str
    exc_info_message: str


class FlowRunner(SchematicProcessor[Product]):
    def __init__(self, flow: Flow, extended_parsers: dict[type, ExtendedParser]):
        """
        Runs a flow
        :param extended_parsers: maps betweena speciall parser base and it's runner
        """
        self.flow = flow
        self._extended_parsers = extended_parsers

    @override
    async def process_schema(
        self, schema: Product, transaction: Transaction
    ) -> list[SchematicResult]:
        results: list[SchematicResult] = []
        products = [schema]
        while len(products) > 0:
            product = products.pop(0)
            for destination in self.flow.get_destinations(product):
                results.append(
                    SchematicResult(
                        schema=product, destination=destination, transaction=transaction
                    )
                )
            parsers = self.flow.get_parsers(product)
            for parser in parsers:
                try:
                    for base, extended_parser in self._extended_parsers.items():
                        if isinstance(parser, base):
                            child_products = await extended_parser.run_for_base(
                                base=parser, product=product, transaction=transaction
                            )
                            break
                    else:
                        child_products = parser.parse(product.clone())
                except Exception as e:
                    logger.exception("Error occurred while parsing product")
                    results.append(self.handle_bad_product(product, e, transaction))
                products.extend(child_products)
        return results

    def handle_bad_product(
        self, product: Product, error: Exception, transaction: Transaction
    ) -> SchematicResult:
        bad_product = BadProduct(
            product_type=product.product_type,
            exc_info_type=type(error).__name__,
            exc_info_message=str(error),
        )
        return SchematicResult(
            schema=bad_product,
            destination=BAD_PRODUCT_DESTINATION,
            transaction=transaction,
        )
