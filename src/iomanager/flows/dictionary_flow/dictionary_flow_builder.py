from typing import override

from iomanager.flows.dictionary_flow.dictionary_flow import DictionaryFlow
from iomanager.flows.flow_builder import FlowBuilder
from iomanager.flows.parsers.parser import Parser
from iomanager.flows.product import Product

PUBLISH_PRODUCT_TYPE = "__PUBLISH_PRODUCT_TYPE__"
FIRST_PARSER_PRODUCT_TYPE = "__FIRST_PARSER_PRODUCT_TYPE__"
PUBLISH_DESTINATION = "PUBLISH"
OUTPUT_DESTINATION = "OUTPUT"


class PublishHandlingParser(Parser):
    @override
    def parse(self, product: Product) -> list[Product]:
        publish_product = product.clone()
        publish_product.product_type = PUBLISH_PRODUCT_TYPE
        return [publish_product]


class DictionaryFlowBuilder(FlowBuilder):
    def __init__(self):
        self._flow = DictionaryFlow()
        self._flow.register_destination(PUBLISH_PRODUCT_TYPE, PUBLISH_DESTINATION)

        self._publish_handlng_parser = PublishHandlingParser()

    @override
    def register_parser(self, product_type: str, parser: Parser):
        self._flow.register_parser(product_type, parser)

    @override
    def register_first_parser(self, parser: Parser):
        self._flow.register_parser(FIRST_PARSER_PRODUCT_TYPE, parser)

    @override
    def register_subscriber_parser(self, parser: Parser):
        self._flow.register_parser(PUBLISH_PRODUCT_TYPE, parser)

    @override
    def register_another_flow(self, product_type: str, other_flow_name: str):
        self._flow.register_destination(product_type, other_flow_name)

    @override
    def register_publish_product(self, product_type: str):
        self._flow.register_parser(product_type, self._publish_handlng_parser)

    @override
    def register_output_product(self, product_type: str):
        self._flow.register_destination(product_type, OUTPUT_DESTINATION)
