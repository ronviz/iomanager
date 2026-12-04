from abc import ABC, abstractmethod

from iomanager.flows.parsers.parser import Parser


class FlowBuilder(ABC):
    @abstractmethod
    def register_parser(self, product_type: str, parser: Parser):
        pass

    @abstractmethod
    def register_first_parser(self, parser: Parser):
        pass

    @abstractmethod
    def register_subscriber_parser(self, parser: Parser):
        pass

    @abstractmethod
    def register_another_flow(self, product_type: str, other_flow_name: str):
        pass

    @abstractmethod
    def register_publish_product(self, product_type: str):
        pass

    @abstractmethod
    def register_output_product(self, product_type: str):
        pass
