import logging
from typing import override

from iomanager.flows.extended_parsers.extended_parser import ExtendedParser
from iomanager.flows.extended_parsers.uniparser import (
    UniparerRunner,
    UniparserBase,
    UniparserRunner,
)
from iomanager.flows.flow import Flow
from iomanager.flows.product import Product
from iomanager.hasher.sha_256_hasher import Sha256Hasher
from iomanager.iomanager import IOManager
from iomanager.lock.lock_factory import LockFactory
from iomanager.redis import RedisMessageStoreManager
from iomanager.schematics.schematic_processor import SchematicProcessor, SchematicResult
from iomanager.serializer.json_serializer import JsonSerializer
from iomanager.store.message_store_manager import MessageStoreManager
from iomanager.transaction.transaction import Transaction

logger = logging.getLogger(__name__)


BAD_PRODUCT_DESTINATION = "BAD"


class BadProduct(Product):
    exc_info_type: str
    exc_info_message: str


class FlowRunner(SchematicProcessor[Product]):
    def __init__(
        self,
        flow: Flow,
        uniparser_metadata_message_store_manager: MessageStoreManager,
        uniparser_metadata_message_store_name: str,
        uniparser_segments_message_store_manager: MessageStoreManager,
        uniparser_segments_message_store_name: str,
        uniparser_lock_factory: LockFactory,
        stateful_parser_message_store_manager: MessageStoreManager,
        stateful_parser_message_store_name: str,
    ):
        self.flow = flow
        self._uniparser_metadata_message_store_manager = (
            uniparser_metadata_message_store_manager
        )
        self._uniparser_metadata_message_store_name = (
            uniparser_metadata_message_store_name
        )
        self._uniparser_segments_message_store_manager = (
            uniparser_segments_message_store_manager
        )
        self._uniparser_segments_message_store_name = (
            uniparser_segments_message_store_name
        )
        self._uniparser_lock_factory = uniparser_lock_factory
        self._stateful_parser_message_store_manager = (
            stateful_parser_message_store_manager
        )
        self._stateful_parser_message_store_name = stateful_parser_message_store_name
        # maps betweena speciall parser base and it's runner
        self._extended_parsers = {}

    @override
    async def start(self) -> None:
        await self._uniparser_metadata_message_store_manager.connect()
        await self._uniparser_segments_message_store_manager.connect()
        await self._stateful_parser_message_store_manager.connect()

        if isinstance(self._uniparser_lock_factory, IOManager):
            self._uniparser_lock_factory.connect()

        self._extended_parsers = {
            UniparserBase: UniparserRunner(
                lock_factory=self._uniparser_lock_factory,
                segments_message_store=self._uniparser_segments_message_store_manager.get_message_store(
                    self._uniparser_segments_message_store_name
                ),
                metadata_message_store=self._uniparser_metadata_message_store_manager.get_message_store(
                    self._uniparser_metadata_message_store_name
                ),
                hasher=Sha256Hasher(serializer=JsonSerializer()),
            )
        }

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
